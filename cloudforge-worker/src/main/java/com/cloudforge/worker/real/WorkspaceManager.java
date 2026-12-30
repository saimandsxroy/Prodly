package com.cloudforge.worker.real;

import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend.LogEmitter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Manages isolated temporary build workspaces under {@code /tmp/cloudforge-builds/{deploymentId}}
 * with strict repository URL allowlisting and path-traversal protection.
 */
@Component
public class WorkspaceManager {

    private static final Pattern SAFE_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]{1,128}$");
    private static final Pattern SAFE_BRANCH_PATTERN = Pattern.compile("^[a-zA-Z0-9._/-]{1,128}$");

    private final Path sandboxRoot;
    private final Path buildRoot;
    private final List<String> allowedGitPrefixes;
    private final long gitCloneTimeoutSeconds;

    public WorkspaceManager(
            @Value("${cloudforge.worker.real.sandbox-dir:./sandbox-apps}") String sandboxDir,
            @Value("${cloudforge.worker.real.build-root-dir:/tmp/cloudforge-builds}") String buildRootDir,
            @Value("${cloudforge.worker.real.allowed-git-prefixes:https://github.com/}") String allowedPrefixesCsv,
            @Value("${cloudforge.worker.real.git-clone-timeout-seconds:120}") long gitCloneTimeoutSeconds) {
        this.sandboxRoot = resolveSandboxRoot(sandboxDir).toAbsolutePath().normalize();
        this.buildRoot = Paths.get(buildRootDir).toAbsolutePath().normalize();
        this.allowedGitPrefixes = parsePrefixes(allowedPrefixesCsv);
        this.gitCloneTimeoutSeconds = Math.max(10L, gitCloneTimeoutSeconds);
    }

    public Path resolveWorkspace(String deploymentId) {
        validateSafeId(deploymentId, "deploymentId");
        Path workspace = buildRoot.resolve(deploymentId).normalize();
        if (!workspace.startsWith(buildRoot)) {
            throw new IllegalArgumentException("Invalid workspace path for deploymentId: " + deploymentId);
        }
        return workspace;
    }

    public Path cloneIntoWorkspace(
            String repoUrl,
            String branch,
            String commitSha,
            String deploymentId,
            LogEmitter logEmitter) throws IOException, InterruptedException {
        Objects.requireNonNull(repoUrl, "repoUrl must not be null");
        Path workspace = resolveWorkspace(deploymentId);
        deleteDirectoryQuietly(workspace);
        Files.createDirectories(workspace);

        if (repoUrl.startsWith("sandbox://")) {
            String sandboxName = repoUrl.substring("sandbox://".length()).trim();
            validateSafeId(sandboxName, "sandbox app name");
            Path sourceDir = sandboxRoot.resolve(sandboxName).normalize();
            if (!sourceDir.startsWith(sandboxRoot) || !Files.isDirectory(sourceDir)) {
                throw new IllegalArgumentException("Sandbox application not found: " + sandboxName + " in " + sandboxRoot);
            }
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                    "[CLONE] Copying sandbox app '" + sandboxName + "' into " + workspace);
            copyDirectory(sourceDir, workspace);
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                    "[CLONE] Workspace ready for commit=" + commitSha + " branch=" + branch);
            return workspace;
        }

        validateAllowlistedGitUrl(repoUrl);
        String safeBranch = (branch == null || branch.isBlank()) ? "main" : branch.trim();
        if (!SAFE_BRANCH_PATTERN.matcher(safeBranch).matches() || safeBranch.contains("..")) {
            throw new IllegalArgumentException("Unsafe git branch name: " + safeBranch);
        }

        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[CLONE] Cloning allowlisted repository " + repoUrl + " (branch=" + safeBranch + ")");

        ProcessBuilder pb = new ProcessBuilder(
                "git", "clone", "--depth", "1", "--branch", safeBranch, repoUrl, workspace.toString());
        pb.redirectErrorStream(true);
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");

        Process process = pb.start();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[CLONE] " + line);
            }
        } finally {
            boolean finished = process.waitFor(gitCloneTimeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                throw new IOException("git clone timed out after " + gitCloneTimeoutSeconds + "s");
            }
        }

        if (process.exitValue() != 0) {
            throw new IOException("git clone failed with exit code " + process.exitValue());
        }

        return workspace;
    }

    public void cleanupWorkspace(String deploymentId) {
        try {
            Path workspace = resolveWorkspace(deploymentId);
            deleteDirectoryQuietly(workspace);
        } catch (Exception ignored) {
            // Best-effort cleanup
        }
    }

    private void validateAllowlistedGitUrl(String repoUrl) {
        URI uri = URI.create(repoUrl.trim());
        if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getUserInfo() != null) {
            throw new IllegalArgumentException("Only credential-free https:// repositories are permitted: " + repoUrl);
        }
        String normalized = uri.toString();
        boolean allowed = allowedGitPrefixes.stream().anyMatch(normalized::startsWith);
        if (!allowed) {
            throw new IllegalArgumentException("Repository URL is not in allowlist: " + repoUrl);
        }
    }

    private static Path resolveSandboxRoot(String configured) {
        Path direct = Paths.get(configured);
        if (Files.isDirectory(direct)) {
            return direct;
        }
        Path parentFallback = Paths.get("..", "sandbox-apps");
        if (Files.isDirectory(parentFallback)) {
            return parentFallback;
        }
        return direct;
    }

    private static List<String> parsePrefixes(String csv) {
        List<String> prefixes = new ArrayList<>();
        if (csv != null) {
            for (String item : csv.split(",")) {
                String trimmed = item.trim();
                if (!trimmed.isEmpty()) {
                    prefixes.add(trimmed);
                }
            }
        }
        return List.copyOf(prefixes);
    }

    private static void validateSafeId(String value, String label) {
        if (value == null || !SAFE_ID_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException("Invalid " + label + ": " + value);
        }
    }

    private static void copyDirectory(Path source, Path target) throws IOException {
        Files.walkFileTree(source, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                Path rel = source.relativize(dir);
                Files.createDirectories(target.resolve(rel));
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Path rel = source.relativize(file);
                Files.copy(file, target.resolve(rel), StandardCopyOption.REPLACE_EXISTING);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    public static void deleteDirectoryQuietly(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try {
            Files.walkFileTree(dir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                    Files.deleteIfExists(d);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException ignored) {
            // Best-effort temp workspace cleanup
        }
    }
}
