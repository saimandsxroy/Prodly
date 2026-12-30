package com.cloudforge.worker.step;

import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * Closed algebraic step-executor contract covering CloudForge pipeline step types:
 * {@code BUILD}, {@code DEPLOY}, {@code PROBE}, and {@code ROLLBACK}.
 */
public sealed interface StepExecutor permits
        StepExecutor.BuildStep,
        StepExecutor.DeployStep,
        StepExecutor.ProbeStep,
        StepExecutor.RollbackStep {

    StepType stepType();

    String deploymentId();

    String nodeId();

    long fencingToken();

    String traceId();

    Duration timeout();

    /**
     * Converts a protobuf {@link TaskAssignment} into the corresponding strongly typed sealed step variant.
     */
    static StepExecutor fromAssignment(TaskAssignment assignment) {
        Objects.requireNonNull(assignment, "assignment must not be null");
        Duration timeout = assignment.getTimeoutMs() > 0
                ? Duration.ofMillis(assignment.getTimeoutMs())
                : Duration.ofMinutes(5);
        Map<String, String> env = Map.copyOf(assignment.getEnvConfigMap());
        Map<String, String> params = Map.copyOf(assignment.getStepParamsMap());

        return switch (assignment.getStepType()) {
            case STEP_TYPE_BUILD -> new BuildStep(
                    assignment.getDeploymentId(),
                    assignment.getNodeId(),
                    assignment.getFencingToken(),
                    assignment.getTraceId(),
                    timeout,
                    assignment.getRepoUrl(),
                    assignment.getCommitSha(),
                    assignment.getImageTag(),
                    env);
            case STEP_TYPE_DEPLOY -> new DeployStep(
                    assignment.getDeploymentId(),
                    assignment.getNodeId(),
                    assignment.getFencingToken(),
                    assignment.getTraceId(),
                    timeout,
                    assignment.getImageTag(),
                    params.getOrDefault("namespace", "cloudforge-apps"),
                    Integer.parseInt(params.getOrDefault("port", "8080")),
                    env);
            case STEP_TYPE_PROBE -> new ProbeStep(
                    assignment.getDeploymentId(),
                    assignment.getNodeId(),
                    assignment.getFencingToken(),
                    assignment.getTraceId(),
                    timeout,
                    params.getOrDefault("targetUrl", ""),
                    params.getOrDefault("healthCheckPath", "/health"),
                    Integer.parseInt(params.getOrDefault("expectedStatus", "200")));
            case STEP_TYPE_ROLLBACK -> new RollbackStep(
                    assignment.getDeploymentId(),
                    assignment.getNodeId(),
                    assignment.getFencingToken(),
                    assignment.getTraceId(),
                    timeout,
                    params.getOrDefault("targetDeploymentId", ""),
                    params.getOrDefault("namespace", "cloudforge-apps"),
                    assignment.getImageTag());
            case STEP_TYPE_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(
                    "Unsupported step type in TaskAssignment: " + assignment.getStepType());
        };
    }

    record BuildStep(
            String deploymentId,
            String nodeId,
            long fencingToken,
            String traceId,
            Duration timeout,
            String repoUrl,
            String commitSha,
            String imageTag,
            Map<String, String> envConfig
    ) implements StepExecutor {
        public BuildStep {
            validateCommon(deploymentId, nodeId, fencingToken, traceId, timeout);
            envConfig = Map.copyOf(envConfig);
        }

        @Override
        public StepType stepType() {
            return StepType.STEP_TYPE_BUILD;
        }
    }

    record DeployStep(
            String deploymentId,
            String nodeId,
            long fencingToken,
            String traceId,
            Duration timeout,
            String imageTag,
            String namespace,
            int containerPort,
            Map<String, String> envConfig
    ) implements StepExecutor {
        public DeployStep {
            validateCommon(deploymentId, nodeId, fencingToken, traceId, timeout);
            if (containerPort < 1 || containerPort > 65535) {
                throw new IllegalArgumentException("containerPort out of range: " + containerPort);
            }
            envConfig = Map.copyOf(envConfig);
        }

        @Override
        public StepType stepType() {
            return StepType.STEP_TYPE_DEPLOY;
        }
    }

    record ProbeStep(
            String deploymentId,
            String nodeId,
            long fencingToken,
            String traceId,
            Duration timeout,
            String targetUrl,
            String healthCheckPath,
            int expectedHttpStatus
    ) implements StepExecutor {
        public ProbeStep {
            validateCommon(deploymentId, nodeId, fencingToken, traceId, timeout);
        }

        @Override
        public StepType stepType() {
            return StepType.STEP_TYPE_PROBE;
        }
    }

    record RollbackStep(
            String deploymentId,
            String nodeId,
            long fencingToken,
            String traceId,
            Duration timeout,
            String targetDeploymentId,
            String namespace,
            String previousImageTag
    ) implements StepExecutor {
        public RollbackStep {
            validateCommon(deploymentId, nodeId, fencingToken, traceId, timeout);
        }

        @Override
        public StepType stepType() {
            return StepType.STEP_TYPE_ROLLBACK;
        }
    }

    private static void validateCommon(
            String deploymentId,
            String nodeId,
            long fencingToken,
            String traceId,
            Duration timeout) {
        if (deploymentId == null || deploymentId.isBlank()) {
            throw new IllegalArgumentException("deploymentId must not be null or blank");
        }
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be null or blank");
        }
        if (fencingToken <= 0) {
            throw new IllegalArgumentException("fencingToken must be positive, got: " + fencingToken);
        }
        if (traceId == null || traceId.isBlank()) {
            throw new IllegalArgumentException("traceId must not be null or blank");
        }
        Objects.requireNonNull(timeout, "timeout must not be null");
    }
}
