package com.cloudforge.worker.real;

import com.cloudforge.proto.orchestrator.v1.LogStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkspaceManagerAndScannerTest {

    @TempDir
    Path tempDir;

    @Test
    void clonesSandboxAppDetectsStackAndRedactsSecurityFindings() throws Exception {
        Path sandboxDir = tempDir.resolve("sandbox-apps");
        Path appDir = sandboxDir.resolve("demo-app");
        Files.createDirectories(appDir.resolve("src"));
        Files.writeString(appDir.resolve("src/App.java"), "public class App { }", StandardCharsets.UTF_8);

        Path buildRoot = tempDir.resolve("builds");
        WorkspaceManager manager = new WorkspaceManager(
                sandboxDir.toString(),
                buildRoot.toString(),
                "https://github.com/",
                30L);

        assertThrows(IllegalArgumentException.class, () ->
                manager.cloneIntoWorkspace("sandbox://../../etc", "main", "abc", "dep-1", (s, l) -> {}));
        assertThrows(IllegalArgumentException.class, () ->
                manager.cloneIntoWorkspace("file:///etc/passwd", "main", "abc", "dep-1", (s, l) -> {}));
        assertThrows(IllegalArgumentException.class, () ->
                manager.cloneIntoWorkspace("https://evil.example.com/repo.git", "main", "abc", "dep-1", (s, l) -> {}));

        Path workspace = manager.cloneIntoWorkspace("sandbox://demo-app", "main", "c1", "dep-valid-1", (s, l) -> {});
        assertTrue(Files.isRegularFile(workspace.resolve("src/App.java")));

        StackDetector detector = new StackDetector();
        Map<String, String> stack = detector.detectAndPrepareDockerfile(workspace, 8080, (s, l) -> {});
        assertEquals("false", stack.get("dockerfile_present"));
        assertTrue(Files.isRegularFile(workspace.resolve("Dockerfile")));

        // Inject a secret to verify scanner catches and redacts it
        Files.writeString(workspace.resolve("config.properties"),
                "AWS_SECRET_ACCESS_KEY=supersecretvalue12345\n", StandardCharsets.UTF_8);

        List<String> scanLogs = new ArrayList<>();
        WorkspaceSecurityScanner scanner = new WorkspaceSecurityScanner();
        Map<String, String> findings = scanner.scan(workspace, (stream, line) -> scanLogs.add(line));
        assertEquals("1", findings.get("secret_findings"));
        assertTrue(scanLogs.stream().noneMatch(l -> l.contains("supersecretvalue12345")));
        assertTrue(scanLogs.stream().anyMatch(l -> l.contains("[REDACTED]")));

        manager.cleanupWorkspace("dep-valid-1");
        assertFalse(Files.exists(workspace));
    }
}
