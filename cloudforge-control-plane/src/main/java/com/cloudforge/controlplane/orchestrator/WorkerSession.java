package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.StepType;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe session state and serialized gRPC {@link StreamObserver} wrapper for a connected worker.
 */
public final class WorkerSession {

    private static final Logger log = LoggerFactory.getLogger(WorkerSession.class);

    public record InFlightTask(
            UUID nodeId,
            UUID dagRunId,
            UUID deploymentId,
            String nodeKey,
            long fencingToken,
            int attempt,
            String traceId,
            Instant assignedAt
    ) {
    }

    private final String workerId;
    private final String hostname;
    private final int maxConcurrentTasks;
    private final Set<StepType> supportedStepTypes;
    private final Map<String, String> labels;
    private final String version;
    private final Instant registeredAt;
    private final StreamObserver<ControlPlaneMessage> outboundObserver;
    private final Object sendLock = new Object();
    private final ConcurrentHashMap<UUID, InFlightTask> activeTasks = new ConcurrentHashMap<>();

    private volatile Instant lastHeartbeatAt;
    private volatile double cpuUtilization;
    private volatile long freeMemoryBytes;
    private volatile boolean closed;

    public WorkerSession(
            String workerId,
            String hostname,
            int maxConcurrentTasks,
            Collection<StepType> supportedStepTypes,
            Map<String, String> labels,
            String version,
            StreamObserver<ControlPlaneMessage> outboundObserver) {
        this.workerId = Objects.requireNonNull(workerId, "workerId must not be null");
        this.hostname = hostname == null ? "unknown" : hostname;
        this.maxConcurrentTasks = Math.max(1, maxConcurrentTasks);
        this.supportedStepTypes = supportedStepTypes == null ? Set.of() : Set.copyOf(supportedStepTypes);
        this.labels = labels == null ? Map.of() : Map.copyOf(labels);
        this.version = version == null ? "0.1.0" : version;
        this.registeredAt = Instant.now();
        this.lastHeartbeatAt = this.registeredAt;
        this.outboundObserver = Objects.requireNonNull(outboundObserver, "outboundObserver must not be null");
    }

    /**
     * Serializes outbound {@code StreamObserver.onNext()} writes per worker stream.
     */
    public boolean send(ControlPlaneMessage message) {
        Objects.requireNonNull(message, "message must not be null");
        synchronized (sendLock) {
            if (closed) {
                return false;
            }
            try {
                outboundObserver.onNext(message);
                return true;
            } catch (Exception ex) {
                closed = true;
                log.warn("Failed sending gRPC message to workerId={}: {}", workerId, ex.getMessage());
                return false;
            }
        }
    }

    public void forceClose(String reason) {
        synchronized (sendLock) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                outboundObserver.onError(Status.UNAVAILABLE
                        .withDescription(reason == null ? "Worker evicted" : reason)
                        .asRuntimeException());
            } catch (Exception ignored) {
                // Stream already closed by client/transport
            }
        }
    }

    public void markClosed() {
        synchronized (sendLock) {
            closed = true;
        }
    }

    public boolean isClosed() {
        return closed;
    }

    public void updateHeartbeat(Instant at, double cpuUtilization, long freeMemoryBytes) {
        this.lastHeartbeatAt = at;
        this.cpuUtilization = cpuUtilization;
        this.freeMemoryBytes = freeMemoryBytes;
    }

    public void registerInFlightTask(InFlightTask task) {
        activeTasks.put(task.nodeId(), task);
    }

    public void clearInFlightTask(UUID nodeId, long fencingToken) {
        activeTasks.computeIfPresent(nodeId, (ignored, existing) ->
                existing.fencingToken() == fencingToken ? null : existing);
    }

    public boolean hasActiveTask(UUID nodeId, long fencingToken) {
        InFlightTask task = activeTasks.get(nodeId);
        return task != null && task.fencingToken() == fencingToken;
    }

    public List<InFlightTask> snapshotActiveTasks() {
        return new ArrayList<>(activeTasks.values());
    }

    public int activeTaskCount() {
        return activeTasks.size();
    }

    public boolean hasCapacity() {
        return !closed && activeTasks.size() < maxConcurrentTasks;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getHostname() {
        return hostname;
    }

    public int getMaxConcurrentTasks() {
        return maxConcurrentTasks;
    }

    public Set<StepType> getSupportedStepTypes() {
        return supportedStepTypes;
    }

    public Map<String, String> getLabels() {
        return labels;
    }

    public String getVersion() {
        return version;
    }

    public Instant getRegisteredAt() {
        return registeredAt;
    }

    public Instant getLastHeartbeatAt() {
        return lastHeartbeatAt;
    }

    public double getCpuUtilization() {
        return cpuUtilization;
    }

    public long getFreeMemoryBytes() {
        return freeMemoryBytes;
    }
}
