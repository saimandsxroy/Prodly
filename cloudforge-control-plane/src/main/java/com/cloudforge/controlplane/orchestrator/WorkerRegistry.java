package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.controlplane.domain.DagNodeEntity;
import com.cloudforge.controlplane.lease.RedisLeaseManager;
import com.cloudforge.controlplane.repository.DagNodeRepository;
import com.cloudforge.controlplane.repository.DagRunRepository;
import com.cloudforge.controlplane.streaming.DeploymentEventPublisher;
import com.cloudforge.controlplane.streaming.DeploymentStreamEvent;
import com.cloudforge.fluxcore.hashing.ConsistentHashRing;
import com.cloudforge.fluxcore.scheduler.RetryDelayHeap;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.Heartbeat;
import com.cloudforge.proto.orchestrator.v1.HeartbeatAck;
import com.cloudforge.proto.orchestrator.v1.RegistrationAck;
import com.cloudforge.proto.orchestrator.v1.WorkerRegistration;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Tracks connected workers, routes tasks via {@link ConsistentHashRing}, manages retry timers via
 * {@link RetryDelayHeap}, and runs a heartbeat/lease watchdog that fails over stalled or crashed workers.
 */
@Component
public class WorkerRegistry implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerRegistry.class);

    public record WorkerSnapshot(
            String workerId,
            String hostname,
            boolean inHashRing,
            int maxConcurrentTasks,
            int activeTasks,
            List<UUID> activeNodeIds,
            double cpuUtilization,
            long freeMemoryBytes,
            Instant registeredAt,
            Instant lastHeartbeatAt,
            String version
    ) {
    }

    public record KillWorkerResult(
            String workerId,
            boolean found,
            List<UUID> failedOverNodeIds
    ) {
    }

    private final ConsistentHashRing hashRing = new ConsistentHashRing(ConsistentHashRing.DEFAULT_VIRTUAL_NODES);
    private final RetryDelayHeap retryDelayHeap = new RetryDelayHeap();
    private final ConcurrentHashMap<String, WorkerSession> sessions = new ConcurrentHashMap<>();

    private final RedisLeaseManager leaseManager;
    private final DagNodeRepository dagNodeRepository;
    private final DagRunRepository dagRunRepository;
    private final DeploymentEventPublisher eventPublisher;
    private final ApplicationEventPublisher applicationEventPublisher;

    private final long heartbeatIntervalMs;
    private final long leaseTtlMs;
    private final long heartbeatTimeoutMs;
    private final long watchdogIntervalMs;

    private final ScheduledExecutorService scheduler;
    private final ExecutorService virtualExecutor;
    private volatile boolean running;

    public WorkerRegistry(
            RedisLeaseManager leaseManager,
            DagNodeRepository dagNodeRepository,
            DagRunRepository dagRunRepository,
            DeploymentEventPublisher eventPublisher,
            ApplicationEventPublisher applicationEventPublisher,
            @Value("${cloudforge.orchestrator.heartbeat-interval-ms:5000}") long heartbeatIntervalMs,
            @Value("${cloudforge.orchestrator.lease-ttl-ms:10000}") long leaseTtlMs,
            @Value("${cloudforge.orchestrator.heartbeat-timeout-ms:10000}") long heartbeatTimeoutMs,
            @Value("${cloudforge.orchestrator.watchdog-interval-ms:2000}") long watchdogIntervalMs) {
        this.leaseManager = Objects.requireNonNull(leaseManager, "leaseManager must not be null");
        this.dagNodeRepository = Objects.requireNonNull(dagNodeRepository, "dagNodeRepository must not be null");
        this.dagRunRepository = Objects.requireNonNull(dagRunRepository, "dagRunRepository must not be null");
        this.eventPublisher = Objects.requireNonNull(eventPublisher, "eventPublisher must not be null");
        this.applicationEventPublisher = Objects.requireNonNull(applicationEventPublisher, "applicationEventPublisher must not be null");
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.leaseTtlMs = leaseTtlMs;
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.watchdogIntervalMs = watchdogIntervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("cf-watchdog-", 0).factory());
        this.virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        running = true;
        scheduler.scheduleWithFixedDelay(
                this::runWatchdogCycle,
                watchdogIntervalMs,
                watchdogIntervalMs,
                TimeUnit.MILLISECONDS);
        log.info("WorkerRegistry watchdog started intervalMs={} heartbeatTimeoutMs={} leaseTtlMs={}",
                watchdogIntervalMs, heartbeatTimeoutMs, leaseTtlMs);
    }

    @Override
    public void stop() {
        running = false;
        scheduler.shutdownNow();
        virtualExecutor.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 100;
    }

    public WorkerSession registerWorker(
            WorkerRegistration registration,
            String traceId,
            StreamObserver<ControlPlaneMessage> outboundObserver) {
        String workerId = registration.getWorkerId();
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }

        WorkerSession previous = sessions.remove(workerId);
        if (previous != null) {
            hashRing.removeNode(workerId);
            previous.forceClose("Superseded by new worker registration");
            failOverSessionTasks(workerId, previous, "Worker re-registered; failing over prior tasks");
        }

        WorkerSession session = new WorkerSession(
                workerId,
                registration.getHostname(),
                registration.getMaxConcurrentTasks(),
                registration.getSupportedStepTypesList(),
                registration.getLabelsMap(),
                registration.getVersion(),
                outboundObserver);

        sessions.put(workerId, session);
        hashRing.addNode(workerId);

        ControlPlaneMessage ack = ControlPlaneMessage.newBuilder()
                .setMessageId(UUID.randomUUID().toString())
                .setTraceId(traceId != null ? traceId : "")
                .setSentAtEpochMillis(System.currentTimeMillis())
                .setRegistrationAck(RegistrationAck.newBuilder()
                        .setAccepted(true)
                        .setReason("Registered in CloudForge Control Plane")
                        .setHeartbeatIntervalMs(heartbeatIntervalMs)
                        .setLeaseTtlMs(leaseTtlMs)
                        .build())
                .build();

        session.send(ack);
        log.info("Registered worker workerId={} hostname={} maxConcurrentTasks={} ringSize={}",
                workerId, session.getHostname(), session.getMaxConcurrentTasks(), hashRing.size());

        virtualExecutor.submit(() ->
                applicationEventPublisher.publishEvent(new OrchestratorEvents.WorkerAvailableEvent(workerId)));
        return session;
    }

    public void handleHeartbeat(Heartbeat heartbeat, String traceId) {
        String workerId = heartbeat.getWorkerId();
        WorkerSession session = sessions.get(workerId);
        if (session == null || session.isClosed()) {
            log.warn("Received heartbeat from unregistered or closed workerId={}", workerId);
            return;
        }

        Instant now = Instant.now();
        session.updateHeartbeat(now, heartbeat.getCpuUtilization(), heartbeat.getFreeMemoryBytes());

        Set<String> reportedActiveIds = Set.copyOf(heartbeat.getActiveNodeIdsList());
        for (WorkerSession.InFlightTask task : session.snapshotActiveTasks()) {
            if (reportedActiveIds.isEmpty() || reportedActiveIds.contains(task.nodeId().toString())) {
                boolean renewed = leaseManager.renewLease(
                        task.nodeId(),
                        workerId,
                        task.fencingToken(),
                        leaseTtlMs);
                if (!renewed) {
                    log.warn("Lease renewal rejected for nodeId={} workerId={} fencingToken={}",
                            task.nodeId(), workerId, task.fencingToken());
                }
            }
        }

        ControlPlaneMessage ack = ControlPlaneMessage.newBuilder()
                .setMessageId(UUID.randomUUID().toString())
                .setTraceId(traceId != null ? traceId : "")
                .setSentAtEpochMillis(now.toEpochMilli())
                .setHeartbeatAck(HeartbeatAck.newBuilder()
                        .setServerEpochMillis(now.toEpochMilli())
                        .build())
                .build();
        session.send(ack);
    }

    /**
     * Selects a live worker using FluxCore {@link ConsistentHashRing} keyed by {@code dagRunId:nodeKey}.
     */
    public Optional<WorkerSession> selectWorkerForNode(UUID dagRunId, String nodeKey) {
        String routingKey = dagRunId + ":" + nodeKey;
        int totalNodes = hashRing.size();
        if (totalNodes == 0) {
            return Optional.empty();
        }

        List<String> candidates = hashRing.getReplicaNodes(routingKey, totalNodes);
        for (String candidateId : candidates) {
            WorkerSession session = sessions.get(candidateId);
            if (session != null && session.hasCapacity()) {
                return Optional.of(session);
            }
        }
        return Optional.empty();
    }

    public Optional<WorkerSession> getSession(String workerId) {
        return Optional.ofNullable(sessions.get(workerId));
    }

    public boolean hasLiveWorkers() {
        return hashRing.size() > 0 && sessions.values().stream().anyMatch(s -> !s.isClosed());
    }

    public void markTaskCompletedOnSession(String workerId, UUID nodeId, long fencingToken) {
        if (workerId == null) {
            return;
        }
        WorkerSession session = sessions.get(workerId);
        if (session != null) {
            session.clearInFlightTask(nodeId, fencingToken);
        }
    }

    public void disconnectWorker(String workerId, WorkerSession expectedSession, String reason) {
        if (workerId == null || expectedSession == null) {
            return;
        }
        boolean removed = sessions.remove(workerId, expectedSession);
        if (!removed) {
            return;
        }
        hashRing.removeNode(workerId);
        expectedSession.markClosed();
        log.warn("Worker disconnected workerId={} reason={}", workerId, reason);
        failOverSessionTasks(workerId, expectedSession, reason);
    }

    public KillWorkerResult killWorker(String workerId) {
        WorkerSession session = sessions.remove(workerId);
        if (session == null) {
            return new KillWorkerResult(workerId, false, List.of());
        }
        hashRing.removeNode(workerId);
        session.forceClose("Chaos kill invoked for worker " + workerId);
        log.warn("CHAOS_KILL_WORKER workerId={} activeTasks={}", workerId, session.activeTaskCount());
        List<UUID> failedOver = failOverSessionTasks(workerId, session, "Chaos kill invoked for worker " + workerId);
        return new KillWorkerResult(workerId, true, failedOver);
    }

    public Instant scheduleRetryWithBackoff(
            UUID nodeId,
            int attempt,
            int priority,
            long baseDelayMs,
            long maxDelayMs) {
        long nowMs = System.currentTimeMillis();
        long nextExecuteAt = retryDelayHeap.offerWithBackoff(
                nodeId.toString(),
                attempt,
                priority,
                nowMs,
                baseDelayMs,
                maxDelayMs);
        long delayMs = Math.max(0L, nextExecuteAt - nowMs);
        scheduler.schedule(this::drainDueRetries, delayMs, TimeUnit.MILLISECONDS);
        return Instant.ofEpochMilli(nextExecuteAt);
    }

    public void scheduleImmediateRetry(UUID nodeId, int attempt, int priority) {
        retryDelayHeap.offer(nodeId.toString(), System.currentTimeMillis(), priority, attempt);
        virtualExecutor.submit(this::drainDueRetries);
    }

    public void scheduleDeferredDispatch(UUID nodeId, int attempt, long delayMs) {
        long targetMs = System.currentTimeMillis() + Math.max(50L, delayMs);
        retryDelayHeap.offer(nodeId.toString(), targetMs, 50, attempt);
        scheduler.schedule(this::drainDueRetries, Math.max(50L, delayMs), TimeUnit.MILLISECONDS);
    }

    public void drainDueRetries() {
        List<RetryDelayHeap.RetryEntry> ready = retryDelayHeap.drainReady(System.currentTimeMillis());
        if (ready.isEmpty()) {
            return;
        }
        for (RetryDelayHeap.RetryEntry entry : ready) {
            UUID nodeId = UUID.fromString(entry.taskId());
            if (!hasLiveWorkers()) {
                retryDelayHeap.offer(
                        entry.taskId(),
                        System.currentTimeMillis() + 250L,
                        entry.priority(),
                        entry.attempt());
                scheduler.schedule(this::drainDueRetries, 250L, TimeUnit.MILLISECONDS);
                continue;
            }
            virtualExecutor.submit(() ->
                    applicationEventPublisher.publishEvent(new OrchestratorEvents.NodeRetryReadyEvent(nodeId)));
        }
    }

    public List<WorkerSnapshot> listWorkers() {
        Set<String> ringNodes = hashRing.getNodes();
        List<WorkerSnapshot> snapshots = new ArrayList<>();
        for (WorkerSession session : sessions.values()) {
            List<UUID> nodeIds = session.snapshotActiveTasks().stream()
                    .map(WorkerSession.InFlightTask::nodeId)
                    .toList();
            snapshots.add(new WorkerSnapshot(
                    session.getWorkerId(),
                    session.getHostname(),
                    ringNodes.contains(session.getWorkerId()),
                    session.getMaxConcurrentTasks(),
                    session.activeTaskCount(),
                    nodeIds,
                    session.getCpuUtilization(),
                    session.getFreeMemoryBytes(),
                    session.getRegisteredAt(),
                    session.getLastHeartbeatAt(),
                    session.getVersion()));
        }
        return snapshots;
    }

    public long getLeaseTtlMs() {
        return leaseTtlMs;
    }

    public int getRingSize() {
        return hashRing.size();
    }

    public int getPendingRetryCount() {
        return retryDelayHeap.size();
    }

    void runWatchdogCycle() {
        try {
            Instant now = Instant.now();
            for (WorkerSession session : sessions.values()) {
                long silentMs = Duration.between(session.getLastHeartbeatAt(), now).toMillis();
                if (silentMs > heartbeatTimeoutMs) {
                    evictAndFailOver(session, "Missed heartbeat for " + silentMs + "ms");
                    continue;
                }

                for (WorkerSession.InFlightTask task : session.snapshotActiveTasks()) {
                    long heldMs = Duration.between(task.assignedAt(), now).toMillis();
                    if (heldMs > 250L && !leaseManager.isLeaseHeldBy(
                            task.nodeId(),
                            session.getWorkerId(),
                            task.fencingToken())) {
                        // Re-verify task is still in-flight on session and RUNNING in PostgreSQL before evicting
                        boolean stillInFlightInDb = session.hasActiveTask(task.nodeId(), task.fencingToken())
                                && dagNodeRepository.findById(task.nodeId())
                                .map(dbNode -> "RUNNING".equals(dbNode.getStatus())
                                        && dbNode.getFencingToken() == task.fencingToken()
                                        && session.getWorkerId().equals(dbNode.getAssignedWorkerId()))
                                .orElse(false);
                        if (stillInFlightInDb) {
                            evictAndFailOver(
                                    session,
                                    "Redis lease expired for node " + task.nodeKey()
                                            + " (fencingToken=" + task.fencingToken() + ")");
                            break;
                        } else {
                            session.clearInFlightTask(task.nodeId(), task.fencingToken());
                        }
                    }
                }
            }
            drainDueRetries();
        } catch (Exception ex) {
            log.warn("Watchdog cycle encountered error: {}", ex.getMessage(), ex);
        }
    }

    private void evictAndFailOver(WorkerSession session, String reason) {
        String workerId = session.getWorkerId();
        if (!sessions.remove(workerId, session)) {
            return;
        }
        hashRing.removeNode(workerId);
        session.forceClose(reason);
        log.warn("WATCHDOG_EVICT_WORKER workerId={} reason={}", workerId, reason);
        failOverSessionTasks(workerId, session, reason);
    }

    private List<UUID> failOverSessionTasks(String workerId, WorkerSession session, String reason) {
        Map<UUID, WorkerSession.InFlightTask> tasksByNode = new LinkedHashMap<>();
        for (WorkerSession.InFlightTask task : session.snapshotActiveTasks()) {
            tasksByNode.put(task.nodeId(), task);
        }

        // Cross-check DB for any RUNNING nodes owned by this worker
        for (DagNodeEntity dbNode : dagNodeRepository.findByAssignedWorkerIdAndStatus(workerId, "RUNNING")) {
            tasksByNode.computeIfAbsent(dbNode.getId(), ignored -> {
                UUID deploymentId = dagRunRepository.findById(dbNode.getDagRunId())
                        .map(run -> run.getDeploymentId())
                        .orElse(null);
                return new WorkerSession.InFlightTask(
                        dbNode.getId(),
                        dbNode.getDagRunId(),
                        deploymentId,
                        dbNode.getNodeKey(),
                        dbNode.getFencingToken(),
                        dbNode.getAttempt(),
                        "",
                        Instant.now());
            });
        }

        List<UUID> failedOverNodeIds = new ArrayList<>();
        Instant now = Instant.now();

        for (WorkerSession.InFlightTask task : tasksByNode.values()) {
            MDC.put("workerId", workerId);
            if (task.deploymentId() != null) {
                MDC.put("deploymentId", task.deploymentId().toString());
            }
            if (task.traceId() != null && !task.traceId().isBlank()) {
                MDC.put("traceId", task.traceId());
            }
            try {
                leaseManager.releaseLease(task.nodeId(), workerId, task.fencingToken());
                int updated = dagNodeRepository.markRetryingWithFencingGuard(
                        task.nodeId(),
                        task.fencingToken(),
                        now,
                        reason);
                if (updated > 0) {
                    failedOverNodeIds.add(task.nodeId());
                    scheduleImmediateRetry(task.nodeId(), task.attempt(), 100);
                    if (task.deploymentId() != null) {
                        eventPublisher.publish(DeploymentStreamEvent.of(
                                "WORKER_FAILED_OVER",
                                task.deploymentId(),
                                task.dagRunId(),
                                task.nodeId(),
                                task.nodeKey(),
                                "RETRYING",
                                workerId,
                                task.fencingToken(),
                                task.attempt(),
                                "Worker " + workerId + " failed over (" + reason + "); rescheduling node",
                                task.traceId()));
                    }
                    log.warn("WORKER_FAILED_OVER nodeId={} nodeKey={} workerId={} fencingToken={}",
                            task.nodeId(), task.nodeKey(), workerId, task.fencingToken());
                }
            } finally {
                MDC.remove("workerId");
                MDC.remove("deploymentId");
                MDC.remove("traceId");
            }
        }
        return failedOverNodeIds;
    }
}
