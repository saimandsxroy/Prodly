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
import com.cloudforge.controlplane.streaming.DeploymentEventPublisher;
import com.cloudforge.controlplane.streaming.DeploymentStreamEvent;
import com.cloudforge.fluxcore.dag.CriticalPathCalculator;
import com.cloudforge.fluxcore.dag.CycleDetector;
import com.cloudforge.fluxcore.dag.DagGraph;
import com.cloudforge.fluxcore.dag.DagNode;
import com.cloudforge.fluxcore.dag.KahnTopologicalScheduler;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.LogChunk;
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
 * and {@link com.cloudforge.fluxcore.scheduler.RetryDelayHeap}) with PostgreSQL fencing tokens and atomic Redis leases.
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

    private final ProjectRepository projectRepository;
    private final DeploymentRepository deploymentRepository;
    private final DagRunRepository dagRunRepository;
    private final DagNodeRepository dagNodeRepository;
    private final DeploymentConfigRepository configRepository;
    private final DeploymentStateMachine deploymentStateMachine;
    private final WorkerRegistry workerRegistry;
    private final RedisLeaseManager leaseManager;
    private final DeploymentEventPublisher eventPublisher;
    private final TransactionTemplate transactionTemplate;

    private final int maxAttempts;
    private final long baseRetryDelayMs;
    private final long maxRetryDelayMs;
    private final long defaultStepTimeoutMs;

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
            TransactionTemplate transactionTemplate,
            @Value("${cloudforge.orchestrator.max-attempts:3}") int maxAttempts,
            @Value("${cloudforge.orchestrator.base-retry-delay-ms:400}") long baseRetryDelayMs,
            @Value("${cloudforge.orchestrator.max-retry-delay-ms:5000}") long maxRetryDelayMs,
            @Value("${cloudforge.orchestrator.default-step-timeout-ms:120000}") long defaultStepTimeoutMs) {
        this.projectRepository = projectRepository;
        this.deploymentRepository = deploymentRepository;
        this.dagRunRepository = dagRunRepository;
        this.dagNodeRepository = dagNodeRepository;
        this.configRepository = configRepository;
        this.deploymentStateMachine = deploymentStateMachine;
        this.workerRegistry = workerRegistry;
        this.leaseManager = leaseManager;
        this.eventPublisher = eventPublisher;
        this.transactionTemplate = transactionTemplate;
        this.maxAttempts = maxAttempts;
        this.baseRetryDelayMs = baseRetryDelayMs;
        this.maxRetryDelayMs = maxRetryDelayMs;
        this.defaultStepTimeoutMs = defaultStepTimeoutMs;
    }

    /**
     * Validates the DAG with {@link CycleDetector}, computes critical path with {@link CriticalPathCalculator},
     * persists deployment/dag_run/dag_nodes inside a single ACID transaction, and dispatches wave-0 nodes.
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
            deploymentRepository.save(deployment);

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

            Map<String, String> envConfig = loadEnvConfig(project.getId(), deployment.getId());
            int attempt = node.getAttempt() + 1;
            String imageTag = "localhost:5050/cloudforge/" + project.getName() + ":" + deployment.getCommitSha();

            Map<String, String> stepParams = new LinkedHashMap<>();
            stepParams.put("projectName", project.getName());
            stepParams.put("branch", deployment.getBranch());
            stepParams.put("nodeKey", node.getNodeKey());
            stepParams.put("targetUrl", "http://" + project.getName() + ".cloudforge.local:8080");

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

        String nodeKey = dagNodeRepository.findById(nodeId)
                .map(DagNodeEntity::getNodeKey)
                .orElse(null);

        String traceId = MDC.get("traceId");
        eventPublisher.publish(DeploymentStreamEvent.logChunk(
                deploymentId,
                dagRunId,
                nodeId,
                nodeKey,
                workerId,
                chunk.getFencingToken(),
                chunk.getStream().name(),
                chunk.getLine(),
                traceId,
                chunk.getTimestampEpochMillis() > 0
                        ? Instant.ofEpochMilli(chunk.getTimestampEpochMillis())
                        : Instant.now()));
    }

    /**
     * Handles {@link StepResult} from a worker with strict PostgreSQL fencing-token guarding.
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

                advanceDagAfterNodeSuccess(dagRunId, deploymentId, result.getOutputsMap(), traceId);
            } else {
                handleFailedOrCancelledStepResult(workerId, result, nodeId, dagRunId, deploymentId, incomingToken, traceId);
            }
        } finally {
            MDC.remove("deploymentId");
            MDC.remove("workerId");
        }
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

        String errorReason = !result.getErrorMessage().isBlank()
                ? result.getErrorMessage()
                : "Step ended with status " + result.getStatus();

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

        transactionTemplate.executeWithoutResult(tx -> {
            dagNodeRepository.cancelRemainingNodes(dagRunId, finishedAt, "Aborted due to failure of " + node.getNodeKey());
            dagRunRepository.transitionStatusIfIn(
                    dagRunId,
                    List.of("PENDING", "RUNNING"),
                    "FAILED",
                    finishedAt);
            deploymentRepository.transitionStatusIfIn(
                    deploymentId,
                    List.of("PENDING", "QUEUED", "RUNNING", "RETRYING"),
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

    private void advanceDagAfterNodeSuccess(
            UUID dagRunId,
            UUID deploymentId,
            Map<String, String> lastOutputs,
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
            for (DagNodeEntity entity : allNodes) {
                entityByKey.put(entity.getNodeKey(), entity);
                fluxNodes.add(new DagNode(
                        entity.getNodeKey(),
                        entity.getStepType(),
                        entity.getEstimatedDurationMs(),
                        Set.copyOf(entity.getDependsOn())));
            }

            DagGraph graph = DagGraph.fromNodes(fluxNodes);
            KahnTopologicalScheduler scheduler = new KahnTopologicalScheduler(graph);
            for (List<String> wave : scheduler.computeExecutionWaves()) {
                for (String key : wave) {
                    DagNodeEntity entity = entityByKey.get(key);
                    if (entity != null && entity.getStatusEnum() == NodeStatus.SUCCEEDED && scheduler.isReady(key)) {
                        scheduler.markCompleted(key);
                    }
                }
            }

            if (scheduler.isAllCompleted()) {
                runCompleted = true;
            } else {
                for (String readyKey : scheduler.getReadyNodes()) {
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
            String activeUrl = lastOutputs != null ? lastOutputs.get("activeUrl") : null;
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
                        activeUrl,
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

    private Map<String, String> loadEnvConfig(UUID projectId, UUID deploymentId) {
        Optional<DeploymentConfigEntity> config = configRepository.findFirstByDeploymentIdOrderByCreatedAtDesc(deploymentId);
        if (config.isEmpty()) {
            config = configRepository.findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(projectId);
        }
        if (config.isEmpty()) {
            return Map.of();
        }
        DeploymentConfigEntity cfg = config.get();
        Map<String, String> env = new LinkedHashMap<>();
        env.put("APP_PORT", String.valueOf(cfg.getPort()));
        env.put("HEALTH_CHECK_PATH", cfg.getHealthCheckPath());
        String raw = cfg.getEnvVarsEncrypted();
        if (raw != null && !raw.isBlank()) {
            for (String pair : raw.split(",")) {
                int eq = pair.indexOf('=');
                if (eq > 0) {
                    env.put(pair.substring(0, eq).trim(), pair.substring(eq + 1).trim());
                }
            }
        }
        return env;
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

    private static String ensureTraceId() {
        String existing = MDC.get("traceId");
        return (existing != null && !existing.isBlank()) ? existing : UUID.randomUUID().toString();
    }
}
