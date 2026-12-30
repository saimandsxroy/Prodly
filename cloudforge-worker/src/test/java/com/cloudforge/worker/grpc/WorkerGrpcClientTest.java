package com.cloudforge.worker.grpc;

import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.RegistrationAck;
import com.cloudforge.proto.orchestrator.v1.StepResult;
import com.cloudforge.proto.orchestrator.v1.StepStatus;
import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;
import com.cloudforge.proto.orchestrator.v1.WorkerMessage;
import com.cloudforge.proto.orchestrator.v1.WorkerOrchestratorGrpc;
import com.cloudforge.worker.step.SimulatedStepExecutionBackend;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerGrpcClientTest {

    @Test
    void registersStreamsLogsAndReturnsFencedStepResultOverNettyGrpc() throws Exception {
        CountDownLatch registered = new CountDownLatch(1);
        CountDownLatch resultReceived = new CountDownLatch(1);
        List<String> loggedLines = new CopyOnWriteArrayList<>();
        AtomicReference<StepResult> capturedResult = new AtomicReference<>();
        AtomicReference<StreamObserver<ControlPlaneMessage>> serverOutbound = new AtomicReference<>();

        Server server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(new WorkerOrchestratorGrpc.WorkerOrchestratorImplBase() {
                    @Override
                    public StreamObserver<WorkerMessage> connectWorker(StreamObserver<ControlPlaneMessage> responseObserver) {
                        serverOutbound.set(responseObserver);
                        return new StreamObserver<>() {
                            @Override
                            public void onNext(WorkerMessage value) {
                                switch (value.getPayloadCase()) {
                                    case REGISTRATION -> {
                                        responseObserver.onNext(ControlPlaneMessage.newBuilder()
                                                .setMessageId("ack-1")
                                                .setTraceId(value.getTraceId())
                                                .setRegistrationAck(RegistrationAck.newBuilder()
                                                        .setAccepted(true)
                                                        .setHeartbeatIntervalMs(5000L)
                                                        .setLeaseTtlMs(10000L)
                                                        .build())
                                                .build());
                                        registered.countDown();
                                    }
                                    case LOG_CHUNK -> loggedLines.add(value.getLogChunk().getLine());
                                    case STEP_RESULT -> {
                                        capturedResult.set(value.getStepResult());
                                        resultReceived.countDown();
                                    }
                                    default -> {
                                    }
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                            }

                            @Override
                            public void onCompleted() {
                                responseObserver.onCompleted();
                            }
                        };
                    }
                })
                .build()
                .start();

        SimulatedStepExecutionBackend backend = new SimulatedStepExecutionBackend(10L, "", "", 0L, "");
        WorkerGrpcClient client = new WorkerGrpcClient(
                backend,
                "worker-unit-1",
                true,
                "localhost",
                server.getPort(),
                4,
                5000L,
                100L,
                1000L);

        try {
            client.start();
            assertTrue(registered.await(5, TimeUnit.SECONDS));

            serverOutbound.get().onNext(ControlPlaneMessage.newBuilder()
                    .setMessageId("task-1")
                    .setTraceId("trace-worker-test")
                    .setTaskAssignment(TaskAssignment.newBuilder()
                            .setFencingToken(42L)
                            .setTraceId("trace-worker-test")
                            .setDeploymentId("dep-1")
                            .setDagRunId("run-1")
                            .setNodeId("node-1")
                            .setNodeKey("BUILD_IMAGE")
                            .setStepType(StepType.STEP_TYPE_BUILD)
                            .setAttempt(1)
                            .setImageTag("localhost:5050/app:v1")
                            .build())
                    .build());

            assertTrue(resultReceived.await(5, TimeUnit.SECONDS));
            StepResult result = capturedResult.get();
            assertNotNull(result);
            assertEquals(42L, result.getFencingToken());
            assertEquals(StepStatus.STEP_STATUS_SUCCEEDED, result.getStatus());
            assertFalse(loggedLines.isEmpty());
        } finally {
            client.stop();
            server.shutdownNow();
        }
    }
}
