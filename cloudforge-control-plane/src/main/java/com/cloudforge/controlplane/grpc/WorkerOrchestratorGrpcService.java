package com.cloudforge.controlplane.grpc;

import com.cloudforge.controlplane.orchestrator.DagOrchestratorService;
import com.cloudforge.controlplane.orchestrator.WorkerRegistry;
import com.cloudforge.controlplane.orchestrator.WorkerSession;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.WorkerMessage;
import com.cloudforge.proto.orchestrator.v1.WorkerOrchestratorGrpc;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Bidirectional gRPC {@code WorkerOrchestrator.ConnectWorker} service implementation.
 */
@Service
public class WorkerOrchestratorGrpcService extends WorkerOrchestratorGrpc.WorkerOrchestratorImplBase {

    private static final Logger log = LoggerFactory.getLogger(WorkerOrchestratorGrpcService.class);

    private final WorkerRegistry workerRegistry;
    private final DagOrchestratorService orchestratorService;

    public WorkerOrchestratorGrpcService(
            WorkerRegistry workerRegistry,
            DagOrchestratorService orchestratorService) {
        this.workerRegistry = workerRegistry;
        this.orchestratorService = orchestratorService;
    }

    @Override
    public StreamObserver<WorkerMessage> connectWorker(StreamObserver<ControlPlaneMessage> responseObserver) {
        return new StreamObserver<>() {
            private volatile WorkerSession boundSession;
            private volatile String boundWorkerId;

            @Override
            public void onNext(WorkerMessage message) {
                String traceId = !message.getTraceId().isBlank()
                        ? message.getTraceId()
                        : firstNonBlank(TraceMdcServerInterceptor.TRACE_ID_CTX.get(), UUID.randomUUID().toString());
                String workerId = !message.getWorkerId().isBlank()
                        ? message.getWorkerId()
                        : firstNonBlank(boundWorkerId, TraceMdcServerInterceptor.WORKER_ID_CTX.get());

                MDC.put("traceId", traceId);
                if (workerId != null && !workerId.isBlank()) {
                    MDC.put("workerId", workerId);
                }

                try {
                    switch (message.getPayloadCase()) {
                        case REGISTRATION -> {
                            WorkerSession session = workerRegistry.registerWorker(
                                    message.getRegistration(), traceId, responseObserver);
                            this.boundSession = session;
                            this.boundWorkerId = session.getWorkerId();
                        }
                        case HEARTBEAT -> workerRegistry.handleHeartbeat(message.getHeartbeat(), traceId);
                        case LOG_CHUNK -> {
                            String effectiveWorkerId = workerId != null ? workerId : "unknown";
                            orchestratorService.handleLogChunk(effectiveWorkerId, message.getLogChunk());
                        }
                        case STEP_RESULT -> {
                            String effectiveWorkerId = workerId != null ? workerId : "unknown";
                            orchestratorService.handleStepResult(effectiveWorkerId, message.getStepResult());
                        }
                        case PAYLOAD_NOT_SET -> log.warn("Received WorkerMessage with empty payload from workerId={}", workerId);
                    }
                } catch (Exception ex) {
                    log.error("Error processing WorkerMessage payload={} workerId={}: {}",
                            message.getPayloadCase(), workerId, ex.getMessage(), ex);
                } finally {
                    MDC.remove("traceId");
                    MDC.remove("workerId");
                }
            }

            @Override
            public void onError(Throwable throwable) {
                if (boundWorkerId != null && boundSession != null) {
                    workerRegistry.disconnectWorker(
                            boundWorkerId,
                            boundSession,
                            "gRPC stream error: " + throwable.getMessage());
                }
            }

            @Override
            public void onCompleted() {
                if (boundWorkerId != null && boundSession != null) {
                    workerRegistry.disconnectWorker(boundWorkerId, boundSession, "Worker closed gRPC stream");
                }
                try {
                    responseObserver.onCompleted();
                } catch (Exception ignored) {
                    // Already closed
                }
            }
        };
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.isBlank()) {
            return a;
        }
        return b;
    }
}
