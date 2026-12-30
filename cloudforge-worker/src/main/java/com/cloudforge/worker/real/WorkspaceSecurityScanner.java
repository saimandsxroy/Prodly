package com.cloudforge.worker.real;

import com.cloudforge.fluxcore.security.LogSanitizer;
import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend.LogEmitter;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Lightweight static security scanner inspecting workspace files for leaked API keys,
 * committed {@code .env} files, and root-user {@code Dockerfile} definitions.
 */
@Component
public class WorkspaceSecurityScanner {

    private static final Set<String> SKIPPED_DIRS = Set.of(".git", "target", "node_modules", ".next", "out");

    private static final Pattern HARDCODED_SECRET_PATTERN = Pattern.compile(
            "(AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z\\-_]{20,}|ghp_[0-9A-Za-z]{20,}|github_pat_[0-9A-Za-z_]{20,}|-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----|(?i)\\b(?:API_SECRET|SECRET_KEY|AWS_SECRET_ACCESS_KEY)\\s*=\\s*['\"]?[^\\s'\"]{8,})");

    public Map<String, String> scan(Path workspace, LogEmitter logEmitter) throws IOException {
        List<String> warnings = new ArrayList<>();
        List<String> secretFindings = new ArrayList<>();

        Files.walkFileTree(workspace, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                Path name = dir.getFileName();
                if (name != null && SKIPPED_DIRS.contains(name.toString())) {
                    return FileVisitResult.SKIP_SUBTREE;
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                String fileName = file.getFileName().toString();
                String relPath = workspace.relativize(file).toString();

                if (fileName.startsWith(".env") && !".env.example".equals(fileName)) {
                    warnings.add("Committed dotenv file detected: " + relPath);
                }

                if ("Dockerfile".equals(fileName)) {
                    String content = Files.readString(file, StandardCharsets.UTF_8);
                    boolean hasUserInstruction = content.lines()
                            .map(String::trim)
                            .anyMatch(line -> line.toUpperCase().startsWith("USER ")
                                    && !line.equalsIgnoreCase("USER root"));
                    if (!hasUserInstruction) {
                        warnings.add("Dockerfile runs as root (missing non-root USER instruction)");
                    }
                }

                if (attrs.size() <= 512_000 && isTextFile(fileName)) {
                    List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
                    for (int i = 0; i < lines.size(); i++) {
                        String line = lines.get(i);
                        if (HARDCODED_SECRET_PATTERN.matcher(line).find()) {
                            secretFindings.add(relPath + ":" + (i + 1) + " -> " + LogSanitizer.sanitize(line.trim()));
                        }
                    }
                }
                return FileVisitResult.CONTINUE;
            }
        });

        for (String warning : warnings) {
            logEmitter.emit(LogStream.LOG_STREAM_STDERR, "[SECURITY_SCAN] WARN: " + warning);
        }
        for (String finding : secretFindings) {
            logEmitter.emit(LogStream.LOG_STREAM_STDERR, "[SECURITY_SCAN] FINDING: " + finding);
        }

        if (warnings.isEmpty() && secretFindings.isEmpty()) {
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                    "[SECURITY_SCAN] Workspace passed static checks (0 leaked keys, non-root Dockerfile verified)");
        } else {
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                    "[SECURITY_SCAN] Scan completed with warnings=" + warnings.size()
                            + " secretFindings=" + secretFindings.size());
        }

        Map<String, String> outputs = new LinkedHashMap<>();
        outputs.put("warnings", String.valueOf(warnings.size()));
        outputs.put("secret_findings", String.valueOf(secretFindings.size()));
        return outputs;
    }

    private static boolean isTextFile(String name) {
        String lower = name.toLowerCase();
        return lower.endsWith(".java")
                || lower.endsWith(".yml")
                || lower.endsWith(".yaml")
                || lower.endsWith(".properties")
                || lower.endsWith(".json")
                || lower.endsWith(".js")
                || lower.endsWith(".jsx")
                || lower.endsWith(".xml")
                || lower.endsWith(".sh")
                || lower.equals("dockerfile")
                || lower.startsWith(".env");
    }
}
