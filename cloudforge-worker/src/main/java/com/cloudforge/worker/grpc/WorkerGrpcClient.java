package com.cloudforge.worker.grpc;

import com.cloudforge.fluxcore.security.LogSanitizer;
import com.cloudforge.proto.orchestrator.v1.CancelTask;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.Heartbeat;
import com.cloudforge.proto.orchestrator.v1.LogChunk;
import com.cloudforge.proto.orchestrator.v1.StepResult;
import com.cloudforge.proto.orchestrator.v1.StepStatus;
import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;
import com.cloudforge.proto.orchestrator.v1.WorkerMessage;
import com.cloudforge.proto.orchestrator.v1.WorkerOrchestratorGrpc;
import com.cloudforge.proto.orchestrator.v1.WorkerRegistration;
import com.cloudforge.worker.step.StepExecutionBackend;
import com.cloudforge.worker.step.StepExecutor;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Stateless worker runtime gRPC bidirectional stream client with virtual-thread step execution,
 * serialized {@link StreamObserver} outbound writes, periodic heartbeats, and jittered exponential reconnect.
 */
@Component
public class WorkerGrpcClient implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerGrpcClient.class);

    private record ActiveExecution(
            String nodeId,
            long fencingToken,
            Future<?> future
    ) {
    }

    private final String workerId;
    private final String hostname;
    private final boolean autoConnect;
    private final String controlPlaneHost;
    private final int controlPlanePort;
    private final int maxConcurrentTasks;
    private final long heartbeatIntervalMs;
    private final long reconnectBaseDelayMs;
    private final long reconnectMaxDelayMs;
    private final StepExecutionBackend executionBackend;

    private final Object streamLock = new Object();
    private final ConcurrentHashMap<String, ActiveExecution> activeExecutions = new ConcurrentHashMap<>();
    private final AtomicInteger reconnectAttempt = new AtomicInteger(0);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean reconnectScheduled = new AtomicBoolean(false);

    private ScheduledExecutorService scheduler;
    private ExecutorService taskExecutor;
    private ManagedChannel channel;
    private StreamObserver<WorkerMessage> requestObserver;
    private ScheduledFuture<?> heartbeatFuture;
    private ScheduledFuture<?> reconnectFuture;

    public WorkerGrpcClient(
            StepExecutionBackend executionBackend,
            @Value("${cloudforge.worker.id:}") String configuredWorkerId,
            @Value("${cloudforge.worker.auto-connect:true}") boolean autoConnect,
            @Value("${cloudforge.worker.control-plane-host:localhost}") String controlPlaneHost,
            @Value("${cloudforge.worker.control-plane-grpc-port:9090}") int controlPlanePort,
            @Value("${cloudforge.worker.max-concurrent-tasks:8}") int maxConcurrentTasks,
            @Value("${cloudforge.worker.heartbeat-interval-ms:5000}") long heartbeatIntervalMs,
            @Value("${cloudforge.worker.reconnect-base-delay-ms:500}") long reconnectBaseDelayMs,
            @Value("${cloudforge.worker.reconnect-max-delay-ms:15000}") long reconnectMaxDelayMs) {
        this.executionBackend = Objects.requireNonNull(executionBackend, "executionBackend must not be null");
        this.hostname = resolveHostname();
        this.workerId = (configuredWorkerId != null && !configuredWorkerId.isBlank())
                ? configuredWorkerId.trim()
                : hostname + "-" + UUID.randomUUID().toString().substring(0, 8);
        this.autoConnect = autoConnect;
        this.controlPlaneHost = controlPlaneHost;
        this.controlPlanePort = controlPlanePort;
        this.maxConcurrentTasks = Math.max(1, maxConcurrentTasks);
        this.heartbeatIntervalMs = Math.max(500L, heartbeatIntervalMs);
        this.reconnectBaseDelayMs = Math.max(100L, reconnectBaseDelayMs);
        this.reconnectMaxDelayMs = Math.max(this.reconnectBaseDelayMs, reconnectMaxDelayMs);
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("cf-worker-hb-", 0).factory());
        this.taskExecutor = Executors.newVirtualThreadPerTaskExecutor();

        if (autoConnect) {
            scheduler.execute(this::connectStream);
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        cancelScheduledFutures();
        activeExecutions.values().forEach(exec -> exec.future().cancel(true));
        activeExecutions.clear();
        closeStream();
        shutdownChannel();
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (taskExecutor != null) {
            taskExecutor.shutdownNow();
        }
        log.info("WorkerGrpcClient stopped workerId={}", workerId);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    public String getWorkerId() {
        return workerId;
    }

    public int getActiveTaskCount() {
        return activeExecutions.size();
    }

    private void connectStream() {
        reconnectScheduled.set(false);
        if (!running.get()) {
            return;
        }
        MDC.put("workerId", workerId);
        try {
            closeStream();
            if (channel == null || channel.isShutdown() || channel.isTerminated()) {
                channel = Grpc.newChannelBuilderForAddress(
                                controlPlaneHost,
                                controlPlanePort,
                                InsecureChannelCredentials.create())
                        .build();
            }

            var intercepted = ClientInterceptors.intercept(channel, new TraceMdcClientInterceptor(workerId));
            WorkerOrchestratorGrpc.WorkerOrchestratorStub stub = WorkerOrchestratorGrpc.newStub(intercepted);

            String sessionTraceId = UUID.randomUUID().toString();
            MDC.put("traceId", sessionTraceId);

            StreamObserver<ControlPlaneMessage> inboundObserver = new StreamObserver<>() {
                @Override
                public void onNext(ControlPlaneMessage message) {
                    handleControlPlaneMessage(message);
                }

                @Override
                public void onError(Throwable throwable) {
                    log.warn("Control plane gRPC stream error workerId={}: {}", workerId, throwable.getMessage());
                    onStreamDisconnected();
                }

                @Override
                public void onCompleted() {
                    log.warn("Control plane gRPC stream completed workerId={}", workerId);
                    onStreamDisconnected();
                }
            };

            StreamObserver<WorkerMessage> outbound = stub.connectWorker(inboundObserver);
            synchronized (streamLock) {
                this.requestObserver = outbound;
            }

            sendWorkerMessage(WorkerMessage.newBuilder()
                    .setWorkerId(workerId)
                    .setTraceId(sessionTraceId)
                    .setSentAtEpochMillis(System.currentTimeMillis())
                    .setRegistration(WorkerRegistration.newBuilder()
                            .setWorkerId(workerId)
                            .setHostname(hostname)
                            .setMaxConcurrentTasks(maxConcurrentTasks)
                            .addAllSupportedStepTypes(List.of(
                                    StepType.STEP_TYPE_BUILD,
                                    StepType.STEP_TYPE_DEPLOY,
                                    StepType.STEP_TYPE_PROBE,
                                    StepType.STEP_TYPE_ROLLBACK))
                            .setVersion("0.2.0")
                            .build())
                    .build());

            startHeartbeatLoop();
            reconnectAttempt.set(0);
            log.info("Connected to Control Plane gRPC at {}:{} as workerId={}",
                    controlPlaneHost, controlPlanePort, workerId);
        } catch (Exception ex) {
            log.warn("Failed to connect to Control Plane gRPC at {}:{}: {}",
                    controlPlaneHost, controlPlanePort, ex.getMessage());
            scheduleReconnect();
        } finally {
            MDC.remove("traceId");
            MDC.remove("workerId");
        }
    }

    private void handleControlPlaneMessage(ControlPlaneMessage message) {
        String traceId = message.getTraceId().isBlank() ? UUID.randomUUID().toString() : message.getTraceId();
        MDC.put("traceId", traceId);
        MDC.put("workerId", workerId);
        try {
            switch (message.getPayloadCase()) {
                case REGISTRATION_ACK -> log.info("Worker registration accepted={} reason={} heartbeatMs={} leaseTtlMs={}",
                        message.getRegistrationAck().getAccepted(),
                        message.getRegistrationAck().getReason(),
                        message.getRegistrationAck().getHeartbeatIntervalMs(),
                        message.getRegistrationAck().getLeaseTtlMs());
                case HEARTBEAT_ACK -> log.debug("Received heartbeat ack serverEpochMs={}",
                        message.getHeartbeatAck().getServerEpochMillis());
                case TASK_ASSIGNMENT -> launchTask(message.getTaskAssignment());
                case CANCEL_TASK -> cancelTask(message.getCancelTask());
                case PAYLOAD_NOT_SET -> log.debug("Ignoring empty ControlPlaneMessage");
            }
        } finally {
            MDC.remove("traceId");
            MDC.remove("workerId");
        }
    }

    private void launchTask(TaskAssignment assignment) {
        String nodeId = assignment.getNodeId();
        long fencingToken = assignment.getFencingToken();
        String deploymentId = assignment.getDeploymentId();
        String traceId = assignment.getTraceId().isBlank() ? UUID.randomUUID().toString() : assignment.getTraceId();

        Future<?> future = taskExecutor.submit(() -> {
            MDC.put("traceId", traceId);
            MDC.put("deploymentId", deploymentId);
            MDC.put("workerId", workerId);

            long startMs = System.currentTimeMillis();
            AtomicLong logSeq = new AtomicLong(0L);
            try {
                StepExecutor step = StepExecutor.fromAssignment(assignment);
                List<String> sensitiveValues = LogSanitizer.extractSensitiveValues(assignment.getEnvConfigMap());
                StepExecutionBackend.ExecutionRequest req = new StepExecutionBackend.ExecutionRequest(
                        step,
                        assignment.getDagRunId(),
                        assignment.getNodeKey(),
                        assignment.getAttempt(),
                        assignment.getStepParamsMap(),
                        assignment.getEnvConfigMap());

                StepExecutionBackend.ExecutionOutcome outcome = executionBackend.execute(req, (stream, line) -> {
                    long seq = logSeq.incrementAndGet();
                    String sanitizedLine = LogSanitizer.sanitize(line, sensitiveValues);
                    sendWorkerMessage(WorkerMessage.newBuilder()
                            .setWorkerId(workerId)
                            .setTraceId(traceId)
                            .setSentAtEpochMillis(System.currentTimeMillis())
                            .setLogChunk(LogChunk.newBuilder()
                                    .setDeploymentId(deploymentId)
                                    .setDagRunId(assignment.getDagRunId())
                                    .setNodeId(nodeId)
                                    .setFencingToken(fencingToken)
                                    .setSequence(seq)
                                    .setStream(stream)
                                    .setLine(sanitizedLine)
                                    .setTimestampEpochMillis(System.currentTimeMillis())
                                    .build())
                            .build());
                });

                long durationMs = Math.max(0L, System.currentTimeMillis() - startMs);
                StepStatus status = Thread.currentThread().isInterrupted()
                        ? StepStatus.STEP_STATUS_CANCELLED
                        : (outcome.succeeded() ? StepStatus.STEP_STATUS_SUCCEEDED : StepStatus.STEP_STATUS_FAILED);

                sendWorkerMessage(WorkerMessage.newBuilder()
                        .setWorkerId(workerId)
                        .setTraceId(traceId)
                        .setSentAtEpochMillis(System.currentTimeMillis())
                        .setStepResult(StepResult.newBuilder()
                                .setDeploymentId(deploymentId)
                                .setDagRunId(assignment.getDagRunId())
                                .setNodeId(nodeId)
                                .setFencingToken(fencingToken)
                                .setAttempt(assignment.getAttempt())
                                .setStatus(status)
                                .setExitCode(outcome.exitCode())
                                .setSummary(outcome.summary() == null ? "" : outcome.summary())
                                .setErrorMessage(outcome.errorMessage() == null ? "" : outcome.errorMessage())
                                .setDurationMs(durationMs)
                                .putAllOutputs(outcome.outputs())
                                .build())
                        .build());
            } catch (Exception ex) {
                long durationMs = Math.max(0L, System.currentTimeMillis() - startMs);
                log.error("Task execution failed nodeId={} nodeKey={}: {}",
                        nodeId, assignment.getNodeKey(), ex.getMessage(), ex);
                sendWorkerMessage(WorkerMessage.newBuilder()
                        .setWorkerId(workerId)
                        .setTraceId(traceId)
                        .setSentAtEpochMillis(System.currentTimeMillis())
                        .setStepResult(StepResult.newBuilder()
                                .setDeploymentId(deploymentId)
                                .setDagRunId(assignment.getDagRunId())
                                .setNodeId(nodeId)
                                .setFencingToken(fencingToken)
                                .setAttempt(assignment.getAttempt())
                                .setStatus(StepStatus.STEP_STATUS_FAILED)
                                .setExitCode(1)
                                .setErrorMessage(ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage())
                                .setDurationMs(durationMs)
                                .build())
                        .build());
            } finally {
                activeExecutions.computeIfPresent(nodeId, (ignored, existing) ->
                        existing.fencingToken() == fencingToken ? null : existing);
                MDC.remove("traceId");
                MDC.remove("deploymentId");
                MDC.remove("workerId");
            }
        });

        activeExecutions.put(nodeId, new ActiveExecution(nodeId, fencingToken, future));
    }

    private void cancelTask(CancelTask cancel) {
        ActiveExecution existing = activeExecutions.get(cancel.getNodeId());
        if (existing != null && (cancel.getFencingToken() == 0 || existing.fencingToken() == cancel.getFencingToken())) {
            existing.future().cancel(true);
            log.info("Cancelled running task nodeId={} fencingToken={} reason={}",
                    cancel.getNodeId(), cancel.getFencingToken(), cancel.getReason());
        }
    }

    private void startHeartbeatLoop() {
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
        }
        heartbeatFuture = scheduler.scheduleWithFixedDelay(
                this::sendHeartbeat,
                heartbeatIntervalMs,
                heartbeatIntervalMs,
                TimeUnit.MILLISECONDS);
    }

    private void sendHeartbeat() {
        if (!running.get()) {
            return;
        }
        List<String> activeIds = List.copyOf(activeExecutions.keySet());
        double cpuLoad = resolveCpuLoad();
        long freeMem = Runtime.getRuntime().freeMemory();

        sendWorkerMessage(WorkerMessage.newBuilder()
                .setWorkerId(workerId)
                .setTraceId(UUID.randomUUID().toString())
                .setSentAtEpochMillis(System.currentTimeMillis())
                .setHeartbeat(Heartbeat.newBuilder()
                        .setWorkerId(workerId)
                        .setActiveTasks(activeIds.size())
                        .setCpuUtilization(cpuLoad)
                        .setFreeMemoryBytes(freeMem)
                        .addAllActiveNodeIds(activeIds)
                        .build())
                .build());
    }

    /**
     * Thread-safe serialized {@link StreamObserver#onNext} sender.
     */
    private boolean sendWorkerMessage(WorkerMessage message) {
        synchronized (streamLock) {
            if (requestObserver == null) {
                return false;
            }
            try {
                requestObserver.onNext(message);
                return true;
            } catch (Exception ex) {
                log.warn("Failed sending WorkerMessage workerId={}: {}", workerId, ex.getMessage());
                requestObserver = null;
                return false;
            }
        }
    }

    private void onStreamDisconnected() {
        closeStream();
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
        }
        scheduleReconnect();
    }

    private void scheduleReconnect() {
        if (!running.get() || scheduler == null || scheduler.isShutdown()) {
            return;
        }
        if (!reconnectScheduled.compareAndSet(false, true)) {
            return;
        }
        int attempt = reconnectAttempt.getAndIncrement();
        long cap = reconnectBaseDelayMs;
        for (int i = 0; i < attempt; i++) {
            if (cap >= reconnectMaxDelayMs || cap > reconnectMaxDelayMs / 2L) {
                cap = reconnectMaxDelayMs;
                break;
            }
            cap *= 2L;
        }
        long delayMs = Math.max(100L, ThreadLocalRandom.current().nextLong(Math.min(reconnectBaseDelayMs, cap), cap + 1L));
        log.info("Scheduling worker reconnect attempt={} delayMs={}", attempt + 1, delayMs);
        reconnectFuture = scheduler.schedule(this::connectStream, delayMs, TimeUnit.MILLISECONDS);
    }

    private void closeStream() {
        synchronized (streamLock) {
            if (requestObserver != null) {
                try {
                    requestObserver.onCompleted();
                } catch (Exception ignored) {
                    // Ignore transport teardown errors
                }
                requestObserver = null;
            }
        }
    }

    private void cancelScheduledFutures() {
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
        }
        if (reconnectFuture != null) {
            reconnectFuture.cancel(false);
        }
    }

    private void shutdownChannel() {
        if (channel != null) {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(3, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException ex) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
            channel = null;
        }
    }

    private static double resolveCpuLoad() {
        try {
            double load = ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage();
            return load < 0 ? 0.0 : load;
        } catch (Exception ex) {
            return 0.0;
        }
    }

    private static String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception ex) {
            return "worker";
        }
    }
}
