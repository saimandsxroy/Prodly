package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.controlplane.domain.DagNodeEntity;
import com.cloudforge.controlplane.domain.DagRunEntity;
import com.cloudforge.controlplane.domain.DeploymentConfigEntity;
import com.cloudforge.controlplane.domain.DeploymentEntity;
import com.cloudforge.controlplane.domain.DeploymentEvent;
import com.cloudforge.controlplane.domain.DeploymentState;
import com.cloudforge.controlplane.domain.DeploymentStateMachine;
import com.cloudforge.controlplane.domain.DeploymentStatus;
import com.cloudforge.controlplane.domain.NodeStatus;
import com.cloudforge.controlplane.domain.ProjectEntity;
import com.cloudforge.controlplane.domain.ResourceNotFoundException;
import com.cloudforge.controlplane.lease.RedisLeaseManager;
import com.cloudforge.controlplane.repository.DagNodeRepository;
import com.cloudforge.controlplane.repository.DagRunRepository;
import com.cloudforge.controlplane.repository.DeploymentConfigRepository;
import com.cloudforge.controlplane.repository.DeploymentRepository;
import com.cloudforge.controlplane.repository.ProjectRepository;
import com.cloudforge.controlplane.security.ConfigEncryptionService;
import com.cloudforge.controlplane.streaming.DeploymentEventPublisher;
import com.cloudforge.controlplane.streaming.DeploymentLogService;
import com.cloudforge.controlplane.streaming.DeploymentStreamEvent;
import com.cloudforge.fluxcore.dag.CriticalPathCalculator;
import com.cloudforge.fluxcore.dag.CycleDetector;
import com.cloudforge.fluxcore.dag.DagDependencyResolver;
import com.cloudforge.fluxcore.dag.DagGraph;
import com.cloudforge.fluxcore.dag.DagNode;
import com.cloudforge.fluxcore.dag.KahnTopologicalScheduler;
import com.cloudforge.fluxcore.security.LogSanitizer;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.LogChunk;
import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.proto.orchestrator.v1.StepResult;
import com.cloudforge.proto.orchestrator.v1.StepStatus;
import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Durable DAG orchestrator powered by {@code cloudforge-fluxcore} ({@link CycleDetector},
 * {@link CriticalPathCalculator}, {@link KahnTopologicalScheduler}, {@link com.cloudforge.fluxcore.hashing.ConsistentHashRing},
 * and {@link com.cloudforge.fluxcore.scheduler.RetryDelayHeap}) with PostgreSQL fencing tokens,
 * atomic Redis leases, sanitized log persistence, and automatic/manual rollback.
 */
@Service
public class DagOrchestratorService {

    private static final Logger log = LoggerFactory.getLogger(DagOrchestratorService.class);

    public record TriggerDeploymentResult(
            UUID deploymentId,
            UUID dagRunId,
            String status,
            long criticalPathMs,
            List<List<String>> executionWaves,
            List<UUID> initialNodeIds
    ) {
    }

    public record ManualRollbackResult(
            UUID deploymentId,
            UUID dagRunId,
            UUID rollbackTargetDeploymentId,
            String status,
            String targetImageTag,
            UUID rollbackNodeId
    ) {
    }

    private record ConfigSnapshot(
            Map<String, String> envVars,
            int port,
            String healthCheckPath
    ) {
    }

    private final ProjectRepository projectRepository;
    private final DeploymentRepository deploymentRepository;
    private final DagRunRepository dagRunRepository;
    private final DagNodeRepository dagNodeRepository;
    private final DeploymentConfigRepository configRepository;
    private final DeploymentStateMachine deploymentStateMachine;
    private final WorkerRegistry workerRegistry;
    private final RedisLeaseManager leaseManager;
    private final DeploymentEventPublisher eventPublisher;
    private final DeploymentLogService deploymentLogService;
    private final ConfigEncryptionService encryptionService;
    private final TransactionTemplate transactionTemplate;

    private final int maxAttempts;
    private final long baseRetryDelayMs;
    private final long maxRetryDelayMs;
    private final long defaultStepTimeoutMs;
    private final String registryHost;
    private final String k8sNamespace;
    private final String baseDomain;
    private final int ingressPort;

    private final ConcurrentHashMap<UUID, Object> dagRunLocks = new ConcurrentHashMap<>();

    public DagOrchestratorService(
            ProjectRepository projectRepository,
            DeploymentRepository deploymentRepository,
            DagRunRepository dagRunRepository,
            DagNodeRepository dagNodeRepository,
            DeploymentConfigRepository configRepository,
            DeploymentStateMachine deploymentStateMachine,
            WorkerRegistry workerRegistry,
            RedisLeaseManager leaseManager,
            DeploymentEventPublisher eventPublisher,
            DeploymentLogService deploymentLogService,
            ConfigEncryptionService encryptionService,
            TransactionTemplate transactionTemplate,
            @Value("${cloudforge.orchestrator.max-attempts:3}") int maxAttempts,
            @Value("${cloudforge.orchestrator.base-retry-delay-ms:400}") long baseRetryDelayMs,
            @Value("${cloudforge.orchestrator.max-retry-delay-ms:5000}") long maxRetryDelayMs,
            @Value("${cloudforge.orchestrator.default-step-timeout-ms:300000}") long defaultStepTimeoutMs,
            @Value("${cloudforge.orchestrator.registry-host:localhost:5000}") String registryHost,
            @Value("${cloudforge.orchestrator.k8s-namespace:cloudforge-apps}") String k8sNamespace,
            @Value("${cloudforge.orchestrator.base-domain:127.0.0.1.sslip.io}") String baseDomain,
            @Value("${cloudforge.orchestrator.ingress-port:8088}") int ingressPort) {
        this.projectRepository = projectRepository;
        this.deploymentRepository = deploymentRepository;
        this.dagRunRepository = dagRunRepository;
        this.dagNodeRepository = dagNodeRepository;
        this.configRepository = configRepository;
        this.deploymentStateMachine = deploymentStateMachine;
        this.workerRegistry = workerRegistry;
        this.leaseManager = leaseManager;
        this.eventPublisher = eventPublisher;
        this.deploymentLogService = deploymentLogService;
        this.encryptionService = encryptionService;
        this.transactionTemplate = transactionTemplate;
        this.maxAttempts = maxAttempts;
        this.baseRetryDelayMs = baseRetryDelayMs;
        this.maxRetryDelayMs = maxRetryDelayMs;
        this.defaultStepTimeoutMs = defaultStepTimeoutMs;
        this.registryHost = registryHost;
        this.k8sNamespace = k8sNamespace;
        this.baseDomain = baseDomain;
        this.ingressPort = ingressPort;
    }

    /**
     * Validates the DAG with {@link CycleDetector}, computes critical path with {@link CriticalPathCalculator},
     * snapshots deployment config and previous healthy rollback target inside a single ACID transaction,
     * and dispatches wave-0 nodes.
     */
    public TriggerDeploymentResult triggerDeployment(
            UUID projectId,
            String requestedBranch,
            String requestedCommitSha,
            List<DagPipelineDefinition.NodeSpec> customNodes) {
        Objects.requireNonNull(projectId, "projectId must not be null");

        List<DagPipelineDefinition.NodeSpec> specs =
                (customNodes == null || customNodes.isEmpty())
                        ? DagPipelineDefinition.defaultPipeline()
                        : customNodes;

        DagGraph dagGraph = DagPipelineDefinition.toDagGraph(specs);
        CycleDetector.validateAcyclic(dagGraph);
        CriticalPathCalculator.CriticalPathResult criticalPath = CriticalPathCalculator.calculate(dagGraph);
        List<List<String>> waves = KahnTopologicalScheduler.computeExecutionWaves(dagGraph);

        Set<String> initialWaveKeys = waves.isEmpty() ? Set.of() : Set.copyOf(waves.getFirst());

        TriggerDeploymentResult persisted = transactionTemplate.execute(status -> {
            ProjectEntity project = projectRepository.findById(projectId)
                    .orElseThrow(() -> new ResourceNotFoundException("Project not found: " + projectId));

            Instant now = Instant.now();
            String branch = (requestedBranch == null || requestedBranch.isBlank())
                    ? project.getDefaultBranch()
                    : requestedBranch;
            String commitSha = (requestedCommitSha == null || requestedCommitSha.isBlank())
                    ? UUID.randomUUID().toString().replace("-", "").substring(0, 12)
                    : requestedCommitSha;

            UUID deploymentId = UUID.randomUUID();
            UUID dagRunId = UUID.randomUUID();
            String shortDeploymentId = deploymentId.toString().substring(0, 8);
            String imageTag = registryHost + "/" + project.getName() + ":" + commitSha + "-" + shortDeploymentId;

            DeploymentState deploymentState = new DeploymentState.Pending(now);
            deploymentState = deploymentStateMachine.requireTransition(deploymentState, new DeploymentEvent.QueueRun(now));
            deploymentState = deploymentStateMachine.requireTransition(
                    deploymentState, new DeploymentEvent.StartRun(dagRunId, now));

            DeploymentEntity deployment = new DeploymentEntity(
                    deploymentId,
                    project.getId(),
                    commitSha,
                    branch,
                    deploymentState.status(),
                    now);
            deployment.setImageTag(imageTag);

            deploymentRepository.findFirstByProjectIdAndStatusInOrderByCreatedAtDesc(
                    project.getId(),
                    List.of(DeploymentStatus.SUCCEEDED.name(), DeploymentStatus.LIVE.name()))
                    .ifPresent(prevHealthy -> {
                        deployment.setRollbackTargetDeploymentId(prevHealthy.getId());
                        deployment.setPreviousImageTag(prevHealthy.getImageTag());
                    });

            deploymentRepository.save(deployment);

            // Snapshot current project config onto this deployment so future rollbacks restore exact env vars
            configRepository.findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(project.getId())
                    .ifPresent(projectCfg -> configRepository.save(new DeploymentConfigEntity(
                            UUID.randomUUID(),
                            project.getId(),
                            deploymentId,
                            encryptionService.encrypt(encryptionService.decrypt(projectCfg.getEnvVarsEncrypted())),
                            projectCfg.getPort(),
                            projectCfg.getHealthCheckPath(),
                            now)));

            DagRunEntity dagRun = new DagRunEntity(
                    dagRunId,
                    deploymentId,
                    "RUNNING",
                    criticalPath.totalDurationMs(),
                    now);
            dagRunRepository.save(dagRun);

            List<UUID> waveZeroNodeIds = new ArrayList<>();
            List<DagNodeEntity> nodeEntities = new ArrayList<>(specs.size());

            for (DagPipelineDefinition.NodeSpec spec : specs) {
                UUID nodeId = UUID.randomUUID();
                boolean isWaveZero = initialWaveKeys.contains(spec.nodeKey());
                NodeStatus initialStatus = isWaveZero ? NodeStatus.QUEUED : NodeStatus.PENDING;
                if (isWaveZero) {
                    waveZeroNodeIds.add(nodeId);
                }

                DagNodeEntity entity = new DagNodeEntity(
                        nodeId,
                        dagRunId,
                        spec.nodeKey(),
                        spec.stepType(),
                        initialStatus.name(),
                        spec.dependsOn(),
                        maxAttempts,
                        spec.estimatedDurationMs());
                nodeEntities.add(entity);
            }
            dagNodeRepository.saveAll(nodeEntities);

            return new TriggerDeploymentResult(
                    deploymentId,
                    dagRunId,
                    deploymentState.status().name(),
                    criticalPath.totalDurationMs(),
                    waves,
                    List.copyOf(waveZeroNodeIds));
        });

        Objects.requireNonNull(persisted, "persisted deployment result must not be null");
        String traceId = ensureTraceId();
        MDC.put("deploymentId", persisted.deploymentId().toString());
        try {
            eventPublisher.publish(DeploymentStreamEvent.of(
                    "DEPLOYMENT_STARTED",
                    persisted.deploymentId(),
                    persisted.dagRunId(),
                    null,
                    null,
                    persisted.status(),
                    null,
                    null,
                    null,
                    "Deployment started with criticalPathMs=" + persisted.criticalPathMs(),
                    traceId));

            for (UUID initialNodeId : persisted.initialNodeIds()) {
                Thread.startVirtualThread(() -> dispatchNode(initialNodeId));
            }
            return persisted;
        } finally {
            MDC.remove("deploymentId");
        }
    }

    /**
     * Triggers an on-demand rollback to a previous healthy deployment.
     */
    public ManualRollbackResult triggerManualRollback(UUID deploymentId, UUID requestedTargetId) {
        Objects.requireNonNull(deploymentId, "deploymentId must not be null");

        ManualRollbackResult result = transactionTemplate.execute(tx -> {
            DeploymentEntity source = deploymentRepository.findById(deploymentId)
                    .orElseThrow(() -> new ResourceNotFoundException("Deployment not found: " + deploymentId));

            UUID targetId = requestedTargetId;
            if (targetId == null) {
                if (source.getRollbackTargetDeploymentId() != null) {
                    targetId = source.getRollbackTargetDeploymentId();
                } else if (source.getStatusEnum() == DeploymentStatus.SUCCEEDED
                        || source.getStatusEnum() == DeploymentStatus.LIVE) {
                    targetId = source.getId();
                } else {
                    throw new IllegalArgumentException("No healthy rollback target available for deployment " + deploymentId);
                }
            }

            DeploymentEntity target = deploymentRepository.findById(targetId)
                    .orElseThrow(() -> new ResourceNotFoundException("Target rollback deployment not found: " + deploymentId));

            if (!target.getProjectId().equals(source.getProjectId())) {
                throw new IllegalArgumentException("Target rollback deployment belongs to a different project");
            }
            if (target.getImageTag() == null || target.getImageTag().isBlank()) {
                throw new IllegalArgumentException("Target rollback deployment has no image_tag recorded: " + target.getId());
            }

            Instant now = Instant.now();
            UUID rollbackDeploymentId = UUID.randomUUID();
            UUID rollbackRunId = UUID.randomUUID();
            UUID rollbackNodeId = UUID.randomUUID();

            DeploymentEntity rollbackDeployment = new DeploymentEntity(
                    rollbackDeploymentId,
                    source.getProjectId(),
                    target.getCommitSha(),
                    target.getBranch(),
                    DeploymentStatus.ROLLING_BACK,
                    now);
            rollbackDeployment.setRollbackTargetDeploymentId(target.getId());
            rollbackDeployment.setPreviousImageTag(target.getImageTag());
            rollbackDeployment.setImageTag(target.getImageTag());
            deploymentRepository.save(rollbackDeployment);

            configRepository.findFirstByDeploymentIdOrderByCreatedAtDesc(target.getId())
                    .or(() -> configRepository.findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(source.getProjectId()))
                    .ifPresent(targetCfg -> configRepository.save(new DeploymentConfigEntity(
                            UUID.randomUUID(),
                            source.getProjectId(),
                            rollbackDeploymentId,
                            encryptionService.encrypt(encryptionService.decrypt(targetCfg.getEnvVarsEncrypted())),
                            targetCfg.getPort(),
                            targetCfg.getHealthCheckPath(),
                            now)));

            dagRunRepository.save(new DagRunEntity(
                    rollbackRunId,
                    rollbackDeploymentId,
                    "RUNNING",
                    2_000L,
                    now));

            dagNodeRepository.save(new DagNodeEntity(
                    rollbackNodeId,
                    rollbackRunId,
                    "ROLLBACK",
                    "ROLLBACK",
                    NodeStatus.QUEUED.name(),
                    List.of(),
                    2,
                    2_000L));

            return new ManualRollbackResult(
                    rollbackDeploymentId,
                    rollbackRunId,
                    target.getId(),
                    DeploymentStatus.ROLLING_BACK.name(),
                    target.getImageTag(),
                    rollbackNodeId);
        });

        Objects.requireNonNull(result, "rollback result must not be null");
        String traceId = ensureTraceId();
        MDC.put("deploymentId", result.deploymentId().toString());
        try {
            eventPublisher.publish(DeploymentStreamEvent.of(
                    "DEPLOYMENT_ROLLING_BACK",
                    result.deploymentId(),
                    result.dagRunId(),
                    result.rollbackNodeId(),
                    "ROLLBACK",
                    DeploymentStatus.ROLLING_BACK.name(),
                    null,
                    null,
                    null,
                    "Manual rollback initiated to deployment " + result.rollbackTargetDeploymentId()
                            + " (" + result.targetImageTag() + ")",
                    traceId));

            Thread.startVirtualThread(() -> dispatchNode(result.rollbackNodeId()));
            return result;
        } finally {
            MDC.remove("deploymentId");
        }
    }

    /**
     * Picks a worker via {@link com.cloudforge.fluxcore.hashing.ConsistentHashRing}, atomically increments
     * {@code fencing_token} in PostgreSQL, acquires an atomic Redis Lua lease, and dispatches via gRPC.
     */
    public void dispatchNode(UUID nodeId) {
        DagNodeEntity node = dagNodeRepository.findById(nodeId).orElse(null);
        if (node == null) {
            return;
        }
        NodeStatus status = node.getStatusEnum();
        if (status != NodeStatus.QUEUED && status != NodeStatus.RETRYING) {
            return;
        }

        Optional<WorkerSession> selectedSession = workerRegistry.selectWorkerForNode(
                node.getDagRunId(), node.getNodeKey());
        if (selectedSession.isEmpty()) {
            log.debug("No live worker available for nodeId={} nodeKey={}; deferring dispatch",
                    nodeId, node.getNodeKey());
            workerRegistry.scheduleDeferredDispatch(nodeId, node.getAttempt(), 200L);
            return;
        }

        WorkerSession session = selectedSession.get();
        String workerId = session.getWorkerId();

        DagRunEntity dagRun = dagRunRepository.findById(node.getDagRunId()).orElse(null);
        if (dagRun == null || !"RUNNING".equals(dagRun.getStatus())) {
            return;
        }
        DeploymentEntity deployment = deploymentRepository.findById(dagRun.getDeploymentId()).orElse(null);
        if (deployment == null || deployment.getStatusEnum().isTerminal()) {
            return;
        }
        ProjectEntity project = projectRepository.findById(deployment.getProjectId()).orElse(null);
        if (project == null) {
            return;
        }

        String traceId = ensureTraceId();
        MDC.put("traceId", traceId);
        MDC.put("deploymentId", deployment.getId().toString());
        MDC.put("workerId", workerId);

        long newFencingToken;
        try {
            newFencingToken = dagNodeRepository.claimAndIncrementFencingToken(nodeId, workerId);
        } catch (RuntimeException ex) {
            log.debug("Skipping dispatch for nodeId={} (claim race or non-claimable): {}", nodeId, ex.getMessage());
            MDC.clear();
            return;
        }

        try {
            long leaseTtlMs = workerRegistry.getLeaseTtlMs();
            boolean leased = leaseManager.acquireLease(nodeId, workerId, newFencingToken, leaseTtlMs);
            if (!leased) {
                log.warn("Failed to acquire Redis lease for nodeId={} workerId={} fencingToken={}",
                        nodeId, workerId, newFencingToken);
                Instant retryAt = workerRegistry.scheduleRetryWithBackoff(
                        nodeId, node.getAttempt() + 1, 50, baseRetryDelayMs, maxRetryDelayMs);
                dagNodeRepository.markRetryingWithFencingGuard(
                        nodeId, newFencingToken, retryAt, "Redis lease contention");
                return;
            }

            boolean isRollbackNode = "ROLLBACK".equalsIgnoreCase(node.getNodeKey())
                    || "ROLLBACK".equalsIgnoreCase(node.getStepType());

            UUID configSourceDeploymentId = (isRollbackNode && deployment.getRollbackTargetDeploymentId() != null)
                    ? deployment.getRollbackTargetDeploymentId()
                    : deployment.getId();

            ConfigSnapshot cfg = loadConfigSnapshot(project.getId(), configSourceDeploymentId);
            Map<String, String> envConfig = new LinkedHashMap<>(cfg.envVars());
            envConfig.putIfAbsent("PORT", String.valueOf(cfg.port()));
            envConfig.putIfAbsent("APP_PORT", String.valueOf(cfg.port()));
            envConfig.putIfAbsent("HEALTH_CHECK_PATH", cfg.healthCheckPath());
            envConfig.put("COMMIT_SHA", deployment.getCommitSha());
            envConfig.put("DEPLOYMENT_ID", deployment.getId().toString());

            int attempt = node.getAttempt() + 1;
            String imageTag = isRollbackNode
                    ? nonBlankOr(deployment.getPreviousImageTag(), deployment.getImageTag())
                    : nonBlankOr(deployment.getImageTag(),
                            registryHost + "/" + project.getName() + ":" + deployment.getCommitSha()
                                    + "-" + deployment.getId().toString().substring(0, 8));

            String host = project.getName() + "." + baseDomain;
            String expectedUrl = "http://" + host + (ingressPort == 80 ? "" : ":" + ingressPort);

            Map<String, String> stepParams = new LinkedHashMap<>();
            stepParams.put("projectName", project.getName());
            stepParams.put("branch", deployment.getBranch());
            stepParams.put("nodeKey", node.getNodeKey());
            stepParams.put("namespace", k8sNamespace);
            stepParams.put("port", String.valueOf(cfg.port()));
            stepParams.put("healthCheckPath", cfg.healthCheckPath());
            stepParams.put("baseDomain", baseDomain);
            stepParams.put("ingressPort", String.valueOf(ingressPort));
            stepParams.put("targetUrl", expectedUrl);
            if (isRollbackNode && deployment.getRollbackTargetDeploymentId() != null) {
                stepParams.put("targetDeploymentId", deployment.getRollbackTargetDeploymentId().toString());
            }
            if (isRollbackNode && deployment.getPreviousImageTag() != null) {
                stepParams.put("previousImageTag", deployment.getPreviousImageTag());
            }

            TaskAssignment assignment = TaskAssignment.newBuilder()
                    .setFencingToken(newFencingToken)
                    .setTraceId(traceId)
                    .setDeploymentId(deployment.getId().toString())
                    .setNodeId(nodeId.toString())
                    .putAllEnvConfig(envConfig)
                    .setDagRunId(dagRun.getId().toString())
                    .setNodeKey(node.getNodeKey())
                    .setStepType(toProtoStepType(node.getStepType()))
                    .setAttempt(attempt)
                    .setTimeoutMs(defaultStepTimeoutMs)
                    .setRepoUrl(project.getRepoUrl())
                    .setCommitSha(deployment.getCommitSha())
                    .setImageTag(imageTag)
                    .putAllStepParams(stepParams)
                    .build();

            ControlPlaneMessage envelope = ControlPlaneMessage.newBuilder()
                    .setMessageId(UUID.randomUUID().toString())
                    .setTraceId(traceId)
                    .setSentAtEpochMillis(System.currentTimeMillis())
                    .setTaskAssignment(assignment)
                    .build();

            WorkerSession.InFlightTask inFlight = new WorkerSession.InFlightTask(
                    nodeId,
                    dagRun.getId(),
                    deployment.getId(),
                    node.getNodeKey(),
                    newFencingToken,
                    attempt,
                    traceId,
                    Instant.now());

            session.registerInFlightTask(inFlight);
            boolean sent = session.send(envelope);
            if (!sent) {
                session.clearInFlightTask(nodeId, newFencingToken);
                leaseManager.releaseLease(nodeId, workerId, newFencingToken);
                Instant retryAt = workerRegistry.scheduleRetryWithBackoff(
                        nodeId, attempt, 100, 50L, 500L);
                dagNodeRepository.markRetryingWithFencingGuard(
                        nodeId, newFencingToken, retryAt, "Worker stream send failed");
                workerRegistry.disconnectWorker(workerId, session, "Outbound gRPC stream send failed");
                return;
            }

            eventPublisher.publish(DeploymentStreamEvent.of(
                    "NODE_DISPATCHED",
                    deployment.getId(),
                    dagRun.getId(),
                    nodeId,
                    node.getNodeKey(),
                    NodeStatus.RUNNING.name(),
                    workerId,
                    newFencingToken,
                    attempt,
                    "Dispatched " + node.getNodeKey() + " to " + workerId + " (token=" + newFencingToken + ")",
                    traceId));

            log.info("Dispatched nodeId={} nodeKey={} workerId={} fencingToken={} attempt={}",
                    nodeId, node.getNodeKey(), workerId, newFencingToken, attempt);
        } finally {
            MDC.remove("traceId");
            MDC.remove("deploymentId");
            MDC.remove("workerId");
        }
    }

    public void handleLogChunk(String workerId, LogChunk chunk) {
        UUID deploymentId = parseUuidOrNull(chunk.getDeploymentId());
        UUID dagRunId = parseUuidOrNull(chunk.getDagRunId());
        UUID nodeId = parseUuidOrNull(chunk.getNodeId());
        if (deploymentId == null || nodeId == null) {
            return;
        }

        DagNodeEntity node = dagNodeRepository.findById(nodeId).orElse(null);
        String nodeKey = node != null ? node.getNodeKey() : null;
        String stepTypeLabel = nodeKey != null ? nodeKey : (node != null ? node.getStepType() : "UNKNOWN");

        String sanitizedLine = LogSanitizer.sanitize(chunk.getLine());
        String level = resolveLogLevel(chunk.getStream(), sanitizedLine);
        Instant timestamp = chunk.getTimestampEpochMillis() > 0
                ? Instant.ofEpochMilli(chunk.getTimestampEpochMillis())
                : Instant.now();

        deploymentLogService.appendAsync(deploymentId, nodeId, stepTypeLabel, level, sanitizedLine, timestamp);

        String traceId = MDC.get("traceId");
        eventPublisher.publish(DeploymentStreamEvent.logChunk(
                deploymentId,
                dagRunId,
                nodeId,
                nodeKey,
                workerId,
                chunk.getFencingToken(),
                chunk.getStream().name(),
                sanitizedLine,
                traceId,
                timestamp));
    }

    /**
     * Handles {@link StepResult} from a worker with strict PostgreSQL fencing-token guarding
     * and automatic rollback support.
     */
    public void handleStepResult(String workerId, StepResult result) {
        UUID nodeId = UUID.fromString(result.getNodeId());
        UUID dagRunId = UUID.fromString(result.getDagRunId());
        UUID deploymentId = UUID.fromString(result.getDeploymentId());
        long incomingToken = result.getFencingToken();
        String traceId = MDC.get("traceId");

        MDC.put("deploymentId", deploymentId.toString());
        MDC.put("workerId", workerId);

        try {
            if (result.getStatus() == StepStatus.STEP_STATUS_SUCCEEDED) {
                Instant finishedAt = Instant.now();
                int updated = dagNodeRepository.updateStatusWithFencingGuard(
                        nodeId,
                        incomingToken,
                        NodeStatus.SUCCEEDED,
                        finishedAt,
                        null,
                        result.getOutputsMap());

                if (updated == 0) {
                    log.warn("STALE_FENCING_TOKEN_REJECTED nodeId={} incomingFencingToken={} workerId={} status={}",
                            nodeId, incomingToken, workerId, result.getStatus());
                    return;
                }

                leaseManager.releaseLease(nodeId, workerId, incomingToken);
                workerRegistry.markTaskCompletedOnSession(workerId, nodeId, incomingToken);

                DagNodeEntity completedNode = dagNodeRepository.findById(nodeId).orElse(null);
                String nodeKey = completedNode != null ? completedNode.getNodeKey() : "";
                int attempt = completedNode != null ? completedNode.getAttempt() : result.getAttempt();

                String activeUrlOut = firstNonBlank(
                        result.getOutputsMap().get("active_url"),
                        result.getOutputsMap().get("activeUrl"));
                String imageTagOut = firstNonBlank(
                        result.getOutputsMap().get("image_tag"),
                        result.getOutputsMap().get("imageTag"));

                boolean isRollbackNode = "ROLLBACK".equalsIgnoreCase(nodeKey)
                        || (completedNode != null && "ROLLBACK".equalsIgnoreCase(completedNode.getStepType()));

                if (!isRollbackNode && (activeUrlOut != null || imageTagOut != null)) {
                    transactionTemplate.executeWithoutResult(tx ->
                            deploymentRepository.updateReleaseMetadata(deploymentId, activeUrlOut, imageTagOut));
                }

                eventPublisher.publish(DeploymentStreamEvent.of(
                        "NODE_SUCCEEDED",
                        deploymentId,
                        dagRunId,
                        nodeId,
                        nodeKey,
                        NodeStatus.SUCCEEDED.name(),
                        workerId,
                        incomingToken,
                        attempt,
                        result.getSummary().isBlank()
                                ? nodeKey + " succeeded"
                                : result.getSummary(),
                        traceId));

                if (isRollbackNode) {
                    handleRollbackNodeSucceeded(deploymentId, dagRunId, nodeId, workerId, incomingToken, attempt, activeUrlOut, traceId);
                } else {
                    advanceDagAfterNodeSuccess(dagRunId, deploymentId, activeUrlOut, imageTagOut, traceId);
                }
            } else {
                handleFailedOrCancelledStepResult(workerId, result, nodeId, dagRunId, deploymentId, incomingToken, traceId);
            }
        } finally {
            MDC.remove("deploymentId");
            MDC.remove("workerId");
        }
    }

    private void handleRollbackNodeSucceeded(
            UUID deploymentId,
            UUID dagRunId,
            UUID rollbackNodeId,
            String workerId,
            long fencingToken,
            int attempt,
            String outputUrl,
            String traceId) {
        Instant finishedAt = Instant.now();
        DeploymentEntity current = deploymentRepository.findById(deploymentId).orElse(null);
        String restoredUrl = outputUrl;
        String restoredImageTag = current != null ? current.getPreviousImageTag() : null;

        if (current != null && current.getRollbackTargetDeploymentId() != null) {
            DeploymentEntity target = deploymentRepository.findById(current.getRollbackTargetDeploymentId()).orElse(null);
            if (target != null) {
                if (target.getActiveUrl() != null && !target.getActiveUrl().isBlank()) {
                    restoredUrl = target.getActiveUrl();
                }
                if (restoredImageTag == null || restoredImageTag.isBlank()) {
                    restoredImageTag = target.getImageTag();
                }
            }
        }

        String finalRestoredUrl = restoredUrl;
        String finalRestoredImageTag = restoredImageTag;
        transactionTemplate.executeWithoutResult(tx -> {
            dagRunRepository.transitionStatusIfIn(
                    dagRunId,
                    List.of("PENDING", "RUNNING"),
                    "FAILED",
                    finishedAt);
            deploymentRepository.transitionStatusIfIn(
                    deploymentId,
                    List.of("ROLLING_BACK", "RUNNING", "FAILED"),
                    DeploymentStatus.ROLLED_BACK.name(),
                    finalRestoredUrl,
                    finalRestoredImageTag,
                    finishedAt);
        });

        dagRunLocks.remove(dagRunId);

        eventPublisher.publish(DeploymentStreamEvent.of(
                "DEPLOYMENT_ROLLED_BACK",
                deploymentId,
                dagRunId,
                rollbackNodeId,
                "ROLLBACK",
                DeploymentStatus.ROLLED_BACK.name(),
                workerId,
                fencingToken,
                attempt,
                "Deployment rolled back cleanly to " + finalRestoredImageTag,
                traceId));
    }

    private void handleFailedOrCancelledStepResult(
            String workerId,
            StepResult result,
            UUID nodeId,
            UUID dagRunId,
            UUID deploymentId,
            long incomingToken,
            String traceId) {
        DagNodeEntity node = dagNodeRepository.findById(nodeId).orElse(null);
        if (node == null || node.getFencingToken() != incomingToken || node.getStatusEnum() != NodeStatus.RUNNING) {
            log.warn("STALE_FENCING_TOKEN_REJECTED nodeId={} incomingFencingToken={} workerId={} status={}",
                    nodeId, incomingToken, workerId, result.getStatus());
            return;
        }

        String errorReason = LogSanitizer.sanitize(!result.getErrorMessage().isBlank()
                ? result.getErrorMessage()
                : "Step ended with status " + result.getStatus());

        boolean retriable = result.getStatus() == StepStatus.STEP_STATUS_FAILED
                && node.getAttempt() < node.getMaxAttempts();

        if (retriable) {
            Instant nextRetryAt = workerRegistry.scheduleRetryWithBackoff(
                    nodeId,
                    node.getAttempt(),
                    50,
                    baseRetryDelayMs,
                    maxRetryDelayMs);

            int updated = dagNodeRepository.markRetryingWithFencingGuard(
                    nodeId, incomingToken, nextRetryAt, errorReason);
            if (updated == 0) {
                log.warn("STALE_FENCING_TOKEN_REJECTED nodeId={} incomingFencingToken={} workerId={} status={}",
                        nodeId, incomingToken, workerId, result.getStatus());
                return;
            }

            leaseManager.releaseLease(nodeId, workerId, incomingToken);
            workerRegistry.markTaskCompletedOnSession(workerId, nodeId, incomingToken);

            eventPublisher.publish(DeploymentStreamEvent.of(
                    "NODE_RETRY_SCHEDULED",
                    deploymentId,
                    dagRunId,
                    nodeId,
                    node.getNodeKey(),
                    NodeStatus.RETRYING.name(),
                    workerId,
                    incomingToken,
                    node.getAttempt(),
                    "Attempt " + node.getAttempt() + "/" + node.getMaxAttempts()
                            + " failed (" + errorReason + "); retry scheduled at " + nextRetryAt,
                    traceId));
            return;
        }

        Instant finishedAt = Instant.now();
        NodeStatus terminalStatus = result.getStatus() == StepStatus.STEP_STATUS_CANCELLED
                ? NodeStatus.CANCELLED
                : NodeStatus.FAILED;

        int updated = dagNodeRepository.updateStatusWithFencingGuard(
                nodeId,
                incomingToken,
                terminalStatus,
                finishedAt,
                errorReason,
                result.getOutputsMap());
        if (updated == 0) {
            log.warn("STALE_FENCING_TOKEN_REJECTED nodeId={} incomingFencingToken={} workerId={} status={}",
                    nodeId, incomingToken, workerId, result.getStatus());
            return;
        }

        leaseManager.releaseLease(nodeId, workerId, incomingToken);
        workerRegistry.markTaskCompletedOnSession(workerId, nodeId, incomingToken);

        eventPublisher.publish(DeploymentStreamEvent.of(
                "NODE_FAILED",
                deploymentId,
                dagRunId,
                nodeId,
                node.getNodeKey(),
                terminalStatus.name(),
                workerId,
                incomingToken,
                node.getAttempt(),
                errorReason,
                traceId));

        DeploymentEntity deployment = deploymentRepository.findById(deploymentId).orElse(null);
        if (result.getStatus() == StepStatus.STEP_STATUS_FAILED && isAutoRollbackEligible(node, deployment)) {
            UUID rollbackNodeId = initiateAutomaticRollback(
                    deployment, dagRunId, node, finishedAt, errorReason, traceId);
            if (rollbackNodeId != null) {
                Thread.startVirtualThread(() -> dispatchNode(rollbackNodeId));
                return;
            }
        }

        transactionTemplate.executeWithoutResult(tx -> {
            dagNodeRepository.cancelRemainingNodes(dagRunId, finishedAt, "Aborted due to failure of " + node.getNodeKey());
            dagRunRepository.transitionStatusIfIn(
                    dagRunId,
                    List.of("PENDING", "RUNNING"),
                    "FAILED",
                    finishedAt);
            deploymentRepository.transitionStatusIfIn(
                    deploymentId,
                    List.of("PENDING", "QUEUED", "RUNNING", "RETRYING", "ROLLING_BACK"),
                    DeploymentStatus.FAILED.name(),
                    null,
                    finishedAt);
        });

        dagRunLocks.remove(dagRunId);

        eventPublisher.publish(DeploymentStreamEvent.of(
                "DEPLOYMENT_FAILED",
                deploymentId,
                dagRunId,
                nodeId,
                node.getNodeKey(),
                DeploymentStatus.FAILED.name(),
                workerId,
                incomingToken,
                node.getAttempt(),
                "Deployment failed on node " + node.getNodeKey() + ": " + errorReason,
                traceId));
    }

    private UUID initiateAutomaticRollback(
            DeploymentEntity deployment,
            UUID dagRunId,
            DagNodeEntity failedNode,
            Instant now,
            String errorReason,
            String traceId) {
        UUID rollbackNodeId = transactionTemplate.execute(tx -> {
            int transitioned = deploymentRepository.transitionStatusIfIn(
                    deployment.getId(),
                    List.of("PENDING", "QUEUED", "RUNNING", "RETRYING"),
                    DeploymentStatus.ROLLING_BACK.name(),
                    null,
                    null);
            if (transitioned == 0) {
                return null;
            }

            dagNodeRepository.cancelRemainingNodes(
                    dagRunId,
                    now,
                    "Skipped due to automatic rollback after failure of " + failedNode.getNodeKey());

            UUID newNodeId = UUID.randomUUID();
            dagNodeRepository.save(new DagNodeEntity(
                    newNodeId,
                    dagRunId,
                    "ROLLBACK",
                    "ROLLBACK",
                    NodeStatus.QUEUED.name(),
                    List.of(failedNode.getNodeKey()),
                    2,
                    2_000L));
            return newNodeId;
        });

        if (rollbackNodeId != null) {
            eventPublisher.publish(DeploymentStreamEvent.of(
                    "DEPLOYMENT_ROLLING_BACK",
                    deployment.getId(),
                    dagRunId,
                    rollbackNodeId,
                    "ROLLBACK",
                    DeploymentStatus.ROLLING_BACK.name(),
                    null,
                    null,
                    null,
                    "Automatic rollback triggered after " + failedNode.getNodeKey()
                            + " failed (" + errorReason + "); restoring " + deployment.getPreviousImageTag(),
                    traceId));
        }
        return rollbackNodeId;
    }

    private static boolean isAutoRollbackEligible(DagNodeEntity failedNode, DeploymentEntity deployment) {
        if (deployment == null) {
            return false;
        }
        if ("ROLLBACK".equalsIgnoreCase(failedNode.getNodeKey())
                || "ROLLBACK".equalsIgnoreCase(failedNode.getStepType())) {
            return false;
        }
        boolean deployOrProbe = "DEPLOY_K8S".equalsIgnoreCase(failedNode.getNodeKey())
                || "HEALTH_CHECK".equalsIgnoreCase(failedNode.getNodeKey())
                || "DEPLOY".equalsIgnoreCase(failedNode.getStepType())
                || "PROBE".equalsIgnoreCase(failedNode.getStepType());
        return deployOrProbe
                && deployment.getRollbackTargetDeploymentId() != null
                && deployment.getPreviousImageTag() != null
                && !deployment.getPreviousImageTag().isBlank();
    }

    private void advanceDagAfterNodeSuccess(
            UUID dagRunId,
            UUID deploymentId,
            String activeUrlOut,
            String imageTagOut,
            String traceId) {
        Object lock = dagRunLocks.computeIfAbsent(dagRunId, ignored -> new Object());
        List<UUID> nodesToDispatch = new ArrayList<>();
        boolean runCompleted = false;

        synchronized (lock) {
            List<DagNodeEntity> allNodes = dagNodeRepository.findByDagRunIdOrderByNodeKeyAsc(dagRunId);
            if (allNodes.isEmpty()) {
                return;
            }

            Map<String, DagNodeEntity> entityByKey = new LinkedHashMap<>(allNodes.size() * 2);
            List<DagNode> fluxNodes = new ArrayList<>(allNodes.size());
            Set<String> succeededKeys = new java.util.HashSet<>();
            for (DagNodeEntity entity : allNodes) {
                entityByKey.put(entity.getNodeKey(), entity);
                if (entity.getStatusEnum() == NodeStatus.SUCCEEDED) {
                    succeededKeys.add(entity.getNodeKey());
                }
                fluxNodes.add(new DagNode(
                        entity.getNodeKey(),
                        entity.getStepType(),
                        entity.getEstimatedDurationMs(),
                        Set.copyOf(entity.getDependsOn())));
            }

            DagDependencyResolver.ResolutionResult resolution =
                    DagDependencyResolver.resolve(fluxNodes, succeededKeys);

            if (resolution.allCompleted()) {
                runCompleted = true;
            } else {
                for (String readyKey : resolution.readyNodeIds()) {
                    DagNodeEntity child = entityByKey.get(readyKey);
                    if (child != null && child.getStatusEnum() == NodeStatus.PENDING) {
                        int transitioned = dagNodeRepository.transitionPendingToQueued(child.getId());
                        if (transitioned > 0) {
                            nodesToDispatch.add(child.getId());
                        }
                    }
                }
            }
        }

        if (runCompleted) {
            Instant finishedAt = Instant.now();
            int updatedDeployments = transactionTemplate.execute(tx -> {
                dagRunRepository.transitionStatusIfIn(
                        dagRunId,
                        List.of("PENDING", "RUNNING"),
                        "SUCCEEDED",
                        finishedAt);
                return deploymentRepository.transitionStatusIfIn(
                        deploymentId,
                        List.of("PENDING", "QUEUED", "RUNNING", "RETRYING"),
                        DeploymentStatus.SUCCEEDED.name(),
                        activeUrlOut,
                        imageTagOut,
                        finishedAt);
            });
            dagRunLocks.remove(dagRunId);

            if (updatedDeployments > 0) {
                eventPublisher.publish(DeploymentStreamEvent.of(
                        "DEPLOYMENT_SUCCEEDED",
                        deploymentId,
                        dagRunId,
                        null,
                        null,
                        DeploymentStatus.SUCCEEDED.name(),
                        null,
                        null,
                        null,
                        "All DAG nodes succeeded",
                        traceId));
            }
            return;
        }

        for (UUID childNodeId : nodesToDispatch) {
            Thread.startVirtualThread(() -> dispatchNode(childNodeId));
        }
    }

    @EventListener
    public void onNodeRetryReady(OrchestratorEvents.NodeRetryReadyEvent event) {
        Thread.startVirtualThread(() -> dispatchNode(event.nodeId()));
    }

    @EventListener
    public void onWorkerAvailable(OrchestratorEvents.WorkerAvailableEvent event) {
        Thread.startVirtualThread(() -> {
            Instant now = Instant.now();
            List<DagNodeEntity> waiting = dagNodeRepository.findByStatusIn(List.of("QUEUED", "RETRYING"));
            for (DagNodeEntity node : waiting) {
                if (node.getNextRetryAt() == null || !node.getNextRetryAt().isAfter(now)) {
                    dispatchNode(node.getId());
                }
            }
        });
    }

    private ConfigSnapshot loadConfigSnapshot(UUID projectId, UUID deploymentId) {
        Optional<DeploymentConfigEntity> config = deploymentId == null
                ? Optional.empty()
                : configRepository.findFirstByDeploymentIdOrderByCreatedAtDesc(deploymentId);
        if (config.isEmpty()) {
            config = configRepository.findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(projectId);
        }
        if (config.isEmpty()) {
            return new ConfigSnapshot(Map.of(), 8080, "/health");
        }
        DeploymentConfigEntity cfg = config.get();
        Map<String, String> envVars = encryptionService.decryptToEnvMap(cfg.getEnvVarsEncrypted());
        return new ConfigSnapshot(envVars, cfg.getPort(), cfg.getHealthCheckPath());
    }

    private static String resolveLogLevel(LogStream stream, String line) {
        if (stream == LogStream.LOG_STREAM_STDERR) {
            return (line.contains("Exception") || line.contains("ERROR")) ? "ERROR" : "WARN";
        }
        if (line.contains("ERROR")) {
            return "ERROR";
        }
        if (line.contains("WARN")) {
            return "WARN";
        }
        return "INFO";
    }

    private static StepType toProtoStepType(String stepType) {
        return switch (stepType.toUpperCase()) {
            case "BUILD" -> StepType.STEP_TYPE_BUILD;
            case "DEPLOY" -> StepType.STEP_TYPE_DEPLOY;
            case "PROBE" -> StepType.STEP_TYPE_PROBE;
            case "ROLLBACK" -> StepType.STEP_TYPE_ROLLBACK;
            default -> StepType.STEP_TYPE_BUILD;
        };
    }

    private static UUID parseUuidOrNull(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.isBlank()) {
            return a;
        }
        return (b != null && !b.isBlank()) ? b : null;
    }

    private static String nonBlankOr(String a, String fallback) {
        return (a != null && !a.isBlank()) ? a : fallback;
    }

    private static String ensureTraceId() {
        String existing = MDC.get("traceId");
        return (existing != null && !existing.isBlank()) ? existing : UUID.randomUUID().toString();
    }
}
