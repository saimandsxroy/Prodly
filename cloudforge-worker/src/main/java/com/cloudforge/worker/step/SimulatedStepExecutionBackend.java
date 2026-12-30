package com.cloudforge.worker.step;

import com.cloudforge.proto.orchestrator.v1.LogStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Phase 2 deterministic sandbox step executor simulating realistic pipeline step execution
 * with configurable latency, failure injection ({@code SIMULATE_FAIL_STEP}, {@code SIMULATE_FAIL_ONCE_STEP}),
 * and stall simulation ({@code SIMULATE_STALL_MS}) for retry/failover verification.
 */
@Component
@ConditionalOnProperty(name = "cloudforge.worker.execution-mode", havingValue = "SIMULATED", matchIfMissing = true)
public class SimulatedStepExecutionBackend implements StepExecutionBackend {

    private final long stepLatencyMs;
    private final String failStep;
    private final String failOnceStep;
    private final long stallMs;
    private final String stallStep;

    public SimulatedStepExecutionBackend(
            @Value("${cloudforge.worker.simulate.step-latency-ms:300}") long stepLatencyMs,
            @Value("${cloudforge.worker.simulate.fail-step:}") String failStep,
            @Value("${cloudforge.worker.simulate.fail-once-step:}") String failOnceStep,
            @Value("${cloudforge.worker.simulate.stall-ms:0}") long stallMs,
            @Value("${cloudforge.worker.simulate.stall-step:}") String stallStep) {
        this.stepLatencyMs = Math.max(0L, stepLatencyMs);
        this.failStep = failStep == null ? "" : failStep.trim();
        this.failOnceStep = failOnceStep == null ? "" : failOnceStep.trim();
        this.stallMs = Math.max(0L, stallMs);
        this.stallStep = stallStep == null ? "" : stallStep.trim();
    }

    @Override
    public ExecutionOutcome execute(ExecutionRequest request, LogEmitter logEmitter) {
        StepExecutor step = request.step();
        String nodeKey = (request.nodeKey() != null && !request.nodeKey().isBlank())
                ? request.nodeKey()
                : step.stepType().name();
        String projectName = request.stepParams().getOrDefault("projectName", "cloudforge-app");

        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[" + nodeKey + "] Starting attempt " + request.attempt()
                        + " (fencingToken=" + step.fencingToken() + ", traceId=" + step.traceId() + ")");

        if (shouldStall(nodeKey)) {
            logEmitter.emit(LogStream.LOG_STREAM_STDERR,
                    "[" + nodeKey + "] Simulating worker stall for " + stallMs + "ms");
            awaitMillis(stallMs);
            if (Thread.currentThread().isInterrupted()) {
                return ExecutionOutcome.failure(130, "Step interrupted/cancelled during stall", Map.of());
            }
        }

        List<String> logLines = buildStepLogs(step, nodeKey, projectName, request);
        long perLineDelay = logLines.isEmpty() ? stepLatencyMs : Math.max(0L, stepLatencyMs / logLines.size());

        for (String line : logLines) {
            if (Thread.currentThread().isInterrupted()) {
                return ExecutionOutcome.failure(130, "Step interrupted/cancelled", Map.of());
            }
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, line);
            if (perLineDelay > 0) {
                awaitMillis(perLineDelay);
            }
        }

        if (matchesTarget(failStep, nodeKey)
                || (matchesTarget(failOnceStep, nodeKey) && request.attempt() <= 1)) {
            String error = "Simulated failure injected for step " + nodeKey + " on attempt " + request.attempt();
            logEmitter.emit(LogStream.LOG_STREAM_STDERR, "[" + nodeKey + "] ERROR: " + error);
            return ExecutionOutcome.failure(1, error, Map.of("failedStep", nodeKey));
        }

        Map<String, String> outputs = new LinkedHashMap<>();
        outputs.put("nodeKey", nodeKey);
        outputs.put("attempt", String.valueOf(request.attempt()));

        switch (step) {
            case StepExecutor.BuildStep b -> {
                if (!b.imageTag().isBlank()) {
                    outputs.put("imageTag", b.imageTag());
                }
            }
            case StepExecutor.DeployStep d -> {
                String activeUrl = "https://" + projectName + ".cloudforge.local";
                outputs.put("namespace", d.namespace());
                outputs.put("activeUrl", activeUrl);
            }
            case StepExecutor.ProbeStep p -> {
                outputs.put("healthCheckPath", p.healthCheckPath());
                outputs.put("httpStatus", String.valueOf(p.expectedHttpStatus()));
            }
            case StepExecutor.RollbackStep r -> outputs.put("targetDeploymentId", r.targetDeploymentId());
        }

        String summary = "[" + nodeKey + "] Completed cleanly in simulated sandbox";
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT, summary);
        return ExecutionOutcome.success(summary, outputs);
    }

    private boolean shouldStall(String nodeKey) {
        if (stallMs <= 0) {
            return false;
        }
        return stallStep.isBlank() || matchesTarget(stallStep, nodeKey);
    }

    private static boolean matchesTarget(String target, String nodeKey) {
        if (target == null || target.isBlank()) {
            return false;
        }
        for (String candidate : target.split(",")) {
            if (candidate.trim().equalsIgnoreCase(nodeKey)) {
                return true;
            }
        }
        return false;
    }

    private static List<String> buildStepLogs(
            StepExecutor step,
            String nodeKey,
            String projectName,
            ExecutionRequest request) {
        return switch (nodeKey.toUpperCase()) {
            case "CLONE" -> List.of(
                    "[CLONE] Fetching repository commit into isolated workspace",
                    "[CLONE] Checked out branch " + request.stepParams().getOrDefault("branch", "main"));
            case "DETECT_STACK" -> List.of(
                    "[DETECT_STACK] Scanning build descriptors (pom.xml / package.json / Dockerfile)",
                    "[DETECT_STACK] Detected Java 21 / Spring Boot workload for " + projectName);
            case "RUN_TESTS" -> List.of(
                    "[RUN_TESTS] Executing unit test suite in sandbox container",
                    "[RUN_TESTS] All assertions passed (0 failures, 0 skipped)");
            case "SECURITY_SCAN" -> List.of(
                    "[SECURITY_SCAN] Scanning dependencies and SBOM for CVEs",
                    "[SECURITY_SCAN] No critical or high vulnerabilities detected");
            case "BUILD_IMAGE" -> List.of(
                    "[BUILD_IMAGE] Running BuildKit rootless OCI build",
                    "[BUILD_IMAGE] Built OCI image layers cleanly");
            case "PUSH_IMAGE" -> List.of(
                    "[PUSH_IMAGE] Pushing OCI manifest to local registry",
                    "[PUSH_IMAGE] Digest verified in registry:2");
            case "DEPLOY_K8S" -> List.of(
                    "[DEPLOY_K8S] Applying Kubernetes Deployment & Service manifests",
                    "[DEPLOY_K8S] Waiting for rollout status ready");
            case "HEALTH_CHECK" -> List.of(
                    "[HEALTH_CHECK] Probing readiness endpoint " + (step instanceof StepExecutor.ProbeStep p ? p.healthCheckPath() : "/health"),
                    "[HEALTH_CHECK] Received HTTP 200 OK");
            case "ACTIVATE_RELEASE" -> List.of(
                    "[ACTIVATE_RELEASE] Shifting ingress traffic to new release",
                    "[ACTIVATE_RELEASE] Release promoted to active URL");
            default -> List.of(
                    "[" + nodeKey + "] Executing " + step.stepType().name() + " step",
                    "[" + nodeKey + "] Step actions verified");
        };
    }

    private static void awaitMillis(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            new CountDownLatch(1).await(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
