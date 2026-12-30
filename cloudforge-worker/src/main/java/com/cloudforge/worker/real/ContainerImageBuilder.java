package com.cloudforge.worker.real;

import com.cloudforge.fluxcore.security.LogSanitizer;
import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend.LogEmitter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Executes stack tests, BuildKit OCI container image builds ({@code DOCKER_BUILDKIT=1}),
 * and registry pushes with bounded timeouts and live sanitized stdout/stderr streaming.
 */
@Component
public class ContainerImageBuilder {

    private final long buildTimeoutSeconds;

    public ContainerImageBuilder(
            @Value("${cloudforge.worker.real.build-timeout-seconds:300}") long buildTimeoutSeconds) {
        this.buildTimeoutSeconds = Math.max(30L, buildTimeoutSeconds);
    }

    public void runTests(Path workspace, LogEmitter logEmitter) throws IOException, InterruptedException {
        if (Files.isRegularFile(workspace.resolve("pom.xml"))) {
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[RUN_TESTS] Running Maven test suite (mvn -B test)");
            runCommand(workspace, List.of("mvn", "-B", "test"), Map.of(), buildTimeoutSeconds, "[RUN_TESTS]", logEmitter);
            return;
        }
        if (Files.isRegularFile(workspace.resolve("package.json"))) {
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[RUN_TESTS] Running npm test --if-present");
            runCommand(workspace, List.of("npm", "test", "--if-present"), Map.of(), buildTimeoutSeconds, "[RUN_TESTS]", logEmitter);
            return;
        }
        Path appJava = workspace.resolve("src/App.java");
        if (Files.isRegularFile(appJava)) {
            Path smokeOut = Files.createTempDirectory("cf-smoke-");
            try {
                logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[RUN_TESTS] Compiling standalone Java source smoke check");
                runCommand(workspace,
                        List.of("javac", "-d", smokeOut.toString(), appJava.toString()),
                        Map.of(),
                        60L,
                        "[RUN_TESTS]",
                        logEmitter);
                logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[RUN_TESTS] Java smoke compilation succeeded");
            } finally {
                WorkspaceManager.deleteDirectoryQuietly(smokeOut);
            }
            return;
        }
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[RUN_TESTS] No test descriptor present; skipping unit tests");
    }

    public void buildImage(Path workspace, String imageTag, LogEmitter logEmitter) throws IOException, InterruptedException {
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[BUILD_IMAGE] Building OCI image with BuildKit: " + imageTag);
        runCommand(
                workspace,
                List.of("docker", "build", "-t", imageTag, "."),
                Map.of("DOCKER_BUILDKIT", "1"),
                buildTimeoutSeconds,
                "[BUILD_IMAGE]",
                logEmitter);
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[BUILD_IMAGE] Built image " + imageTag);
    }

    public void pushImage(Path workspace, String imageTag, LogEmitter logEmitter) throws IOException, InterruptedException {
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[PUSH_IMAGE] Pushing OCI image: " + imageTag);
        runCommand(
                workspace,
                List.of("docker", "push", imageTag),
                Map.of(),
                buildTimeoutSeconds,
                "[PUSH_IMAGE]",
                logEmitter);
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[PUSH_IMAGE] Pushed image " + imageTag);
    }

    private static void runCommand(
            Path workingDir,
            List<String> command,
            Map<String, String> extraEnv,
            long timeoutSeconds,
            String prefix,
            LogEmitter logEmitter) throws IOException, InterruptedException {
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.directory(workingDir.toFile());
        pb.redirectErrorStream(true);
        if (extraEnv != null) {
            pb.environment().putAll(extraEnv);
        }

        Process process = pb.start();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                logEmitter.emit(LogStream.LOG_STREAM_STDOUT, prefix + " " + LogSanitizer.sanitize(line));
            }
        } finally {
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                throw new IOException(prefix + " Command timed out after " + timeoutSeconds + "s: " + command.getFirst());
            }
        }

        if (process.exitValue() != 0) {
            throw new IOException(prefix + " Command failed with exit code " + process.exitValue() + ": " + String.join(" ", command));
        }
    }
}
