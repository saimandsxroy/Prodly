package com.cloudforge.worker.real;

import com.cloudforge.fluxcore.security.LogSanitizer;
import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend;
import com.cloudforge.worker.step.StepExecutor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.util.Map;

/**
 * Real Phase 3 step execution backend combining {@link WorkspaceManager}, {@link StackDetector},
 * {@link WorkspaceSecurityScanner}, {@link ContainerImageBuilder} (BuildKit), and
 * {@link KubernetesDeployer} (Fabric8 Kubernetes Client).
 *
 * <p>Activated when {@code CLOUDFORGE_EXECUTION_MODE=REAL}.</p>
 */
@Component
@ConditionalOnProperty(name = "cloudforge.worker.execution-mode", havingValue = "REAL")
public class RealStepExecutionBackend implements StepExecutionBackend {

    private final WorkspaceManager workspaceManager;
    private final StackDetector stackDetector;
    private final WorkspaceSecurityScanner securityScanner;
    private final ContainerImageBuilder imageBuilder;
    private final KubernetesDeployer kubernetesDeployer;

    public RealStepExecutionBackend(
            WorkspaceManager workspaceManager,
            StackDetector stackDetector,
            WorkspaceSecurityScanner securityScanner,
            ContainerImageBuilder imageBuilder,
            KubernetesDeployer kubernetesDeployer) {
        this.workspaceManager = workspaceManager;
        this.stackDetector = stackDetector;
        this.securityScanner = securityScanner;
        this.imageBuilder = imageBuilder;
        this.kubernetesDeployer = kubernetesDeployer;
    }

    @Override
    public ExecutionOutcome execute(ExecutionRequest request, LogEmitter logEmitter) {
        StepExecutor step = request.step();
        String nodeKey = (request.nodeKey() != null && !request.nodeKey().isBlank())
                ? request.nodeKey().toUpperCase()
                : step.stepType().name();

        String deploymentId = step.deploymentId();
        String projectName = request.stepParams().getOrDefault("projectName", "cloudforge-app");
        String branch = request.stepParams().getOrDefault("branch", "main");
        String namespace = request.stepParams().getOrDefault("namespace", "cloudforge-apps");
        int port = Integer.parseInt(request.stepParams().getOrDefault("port", "8080"));
        String healthCheckPath = request.stepParams().getOrDefault("healthCheckPath", "/health");
        String baseDomain = request.stepParams().getOrDefault("baseDomain", "127.0.0.1.sslip.io");
        int ingressPort = Integer.parseInt(request.stepParams().getOrDefault("ingressPort", "8088"));

        try {
            return switch (nodeKey) {
                case "CLONE" -> {
                    StepExecutor.BuildStep b = requireVariant(step, StepExecutor.BuildStep.class, nodeKey);
                    Path workspace = workspaceManager.cloneIntoWorkspace(
                            b.repoUrl(), branch, b.commitSha(), deploymentId, logEmitter);
                    yield ExecutionOutcome.success("Cloned workspace to " + workspace, Map.of("workspace", workspace.toString()));
                }
                case "DETECT_STACK" -> {
                    Path workspace = workspaceManager.resolveWorkspace(deploymentId);
                    Map<String, String> outputs = stackDetector.detectAndPrepareDockerfile(workspace, port, logEmitter);
                    yield ExecutionOutcome.success("Detected stack " + outputs.get("runtime"), outputs);
                }
                case "RUN_TESTS" -> {
                    Path workspace = workspaceManager.resolveWorkspace(deploymentId);
                    imageBuilder.runTests(workspace, logEmitter);
                    yield ExecutionOutcome.success("Tests passed", Map.of());
                }
                case "SECURITY_SCAN" -> {
                    Path workspace = workspaceManager.resolveWorkspace(deploymentId);
                    Map<String, String> outputs = securityScanner.scan(workspace, logEmitter);
                    yield ExecutionOutcome.success("Security scan complete", outputs);
                }
                case "BUILD_IMAGE" -> {
                    StepExecutor.BuildStep b = requireVariant(step, StepExecutor.BuildStep.class, nodeKey);
                    Path workspace = workspaceManager.resolveWorkspace(deploymentId);
                    try {
                        imageBuilder.buildImage(workspace, b.imageTag(), logEmitter);
                        yield ExecutionOutcome.success("Built " + b.imageTag(), Map.of("image_tag", b.imageTag(), "imageTag", b.imageTag()));
                    } catch (Exception ex) {
                        workspaceManager.cleanupWorkspace(deploymentId);
                        throw ex;
                    }
                }
                case "PUSH_IMAGE" -> {
                    StepExecutor.BuildStep b = requireVariant(step, StepExecutor.BuildStep.class, nodeKey);
                    Path workspace = workspaceManager.resolveWorkspace(deploymentId);
                    try {
                        imageBuilder.pushImage(workspace, b.imageTag(), logEmitter);
                        yield ExecutionOutcome.success("Pushed " + b.imageTag(), Map.of("image_tag", b.imageTag(), "imageTag", b.imageTag()));
                    } finally {
                        workspaceManager.cleanupWorkspace(deploymentId);
                    }
                }
                case "DEPLOY_K8S" -> {
                    StepExecutor.DeployStep d = requireVariant(step, StepExecutor.DeployStep.class, nodeKey);
                    yield kubernetesDeployer.deploy(
                            new KubernetesDeployer.DeployRequest(
                                    d.namespace(),
                                    projectName,
                                    deploymentId,
                                    d.imageTag(),
                                    d.containerPort(),
                                    healthCheckPath,
                                    d.envConfig(),
                                    baseDomain,
                                    ingressPort),
                            logEmitter);
                }
                case "HEALTH_CHECK" -> {
                    StepExecutor.ProbeStep p = requireVariant(step, StepExecutor.ProbeStep.class, nodeKey);
                    yield kubernetesDeployer.waitForReadyAndProbe(
                            new KubernetesDeployer.HealthCheckRequest(
                                    namespace,
                                    projectName,
                                    deploymentId,
                                    p.targetUrl(),
                                    p.healthCheckPath(),
                                    p.expectedHttpStatus(),
                                    request.envConfig()),
                            logEmitter);
                }
                case "ACTIVATE_RELEASE" -> {
                    StepExecutor.DeployStep d = requireVariant(step, StepExecutor.DeployStep.class, nodeKey);
                    yield kubernetesDeployer.confirmReleaseAvailable(
                            d.namespace(),
                            projectName,
                            d.imageTag(),
                            baseDomain,
                            ingressPort,
                            logEmitter);
                }
                case "ROLLBACK" -> {
                    StepExecutor.RollbackStep r = requireVariant(step, StepExecutor.RollbackStep.class, nodeKey);
                    String prevTag = !r.previousImageTag().isBlank()
                            ? r.previousImageTag()
                            : request.stepParams().getOrDefault("previousImageTag", "");
                    yield kubernetesDeployer.rollback(
                            new KubernetesDeployer.RollbackRequest(
                                    r.namespace(),
                                    projectName,
                                    deploymentId,
                                    r.targetDeploymentId(),
                                    prevTag,
                                    port,
                                    healthCheckPath,
                                    request.envConfig(),
                                    baseDomain,
                                    ingressPort),
                            logEmitter);
                }
                default -> throw new IllegalArgumentException("Unsupported REAL step nodeKey: " + nodeKey);
            };
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            logEmitter.emit(LogStream.LOG_STREAM_STDERR, "[" + nodeKey + "] Step interrupted");
            return ExecutionOutcome.failure(130, "Step interrupted: " + ex.getMessage(), Map.of());
        } catch (Exception ex) {
            String safeMessage = LogSanitizer.sanitize(
                    ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage(),
                    LogSanitizer.extractSensitiveValues(request.envConfig()));
            logEmitter.emit(LogStream.LOG_STREAM_STDERR, "[" + nodeKey + "] FAILED: " + safeMessage);
            return ExecutionOutcome.failure(1, safeMessage, Map.of("failedStep", nodeKey));
        }
    }

    private static <T extends StepExecutor> T requireVariant(StepExecutor step, Class<T> type, String nodeKey) {
        if (!type.isInstance(step)) {
            throw new IllegalArgumentException("Step " + nodeKey + " expected " + type.getSimpleName()
                    + " but received " + step.getClass().getSimpleName());
        }
        return type.cast(step);
    }
}
