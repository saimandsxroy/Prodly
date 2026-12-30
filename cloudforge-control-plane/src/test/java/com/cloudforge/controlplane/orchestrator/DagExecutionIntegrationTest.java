package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.controlplane.AbstractIntegrationTest;
import com.cloudforge.controlplane.api.DeploymentController;
import com.cloudforge.controlplane.domain.DagNodeEntity;
import com.cloudforge.controlplane.domain.DagRunEntity;
import com.cloudforge.controlplane.domain.DeploymentEntity;
import com.cloudforge.controlplane.grpc.ControlPlaneGrpcServer;
import com.cloudforge.controlplane.lease.RedisLeaseManager;
import com.cloudforge.controlplane.repository.DagNodeRepository;
import com.cloudforge.controlplane.repository.DagRunRepository;
import com.cloudforge.controlplane.repository.DeploymentRepository;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.LogChunk;
import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.proto.orchestrator.v1.StepResult;
import com.cloudforge.proto.orchestrator.v1.StepStatus;
import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;
import com.cloudforge.proto.orchestrator.v1.WorkerMessage;
import com.cloudforge.proto.orchestrator.v1.WorkerOrchestratorGrpc;
import com.cloudforge.proto.orchestrator.v1.WorkerRegistration;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DagExecutionIntegrationTest extends AbstractIntegrationTest {

    private static final UUID HEALTHY_PROJECT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");

    @Autowired
    private ControlPlaneGrpcServer grpcServer;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private DeploymentRepository deploymentRepository;

    @Autowired
    private DagRunRepository dagRunRepository;

    @Autowired
    private DagNodeRepository dagNodeRepository;

    @Autowired
    private RedisLeaseManager leaseManager;

    @Test
    void executesDiamondDagConcurrentlyAcrossTwoWorkersWithZeroOrphanLeases() throws Exception {
        CountDownLatch workersRegistered = new CountDownLatch(2);
        CountDownLatch parallelBranchesBarrier = new CountDownLatch(2);
        CountDownLatch parallelBranchesConfirmed = new CountDownLatch(2);

        try (TestWorkerHandle w1 = connectTestWorker("worker-1", grpcServer.getBoundPort(), workersRegistered,
                     handleTaskWithBarrier(parallelBranchesBarrier, parallelBranchesConfirmed));
             TestWorkerHandle w2 = connectTestWorker("worker-2", grpcServer.getBoundPort(), workersRegistered,
                     handleTaskWithBarrier(parallelBranchesBarrier, parallelBranchesConfirmed))) {

            assertTrue(workersRegistered.await(5, TimeUnit.SECONDS), "Both workers must register");

            List<DeploymentController.CustomNodeRequest> diamondDag = List.of(
                    new DeploymentController.CustomNodeRequest("CLONE", "BUILD", 200L, List.of()),
                    new DeploymentController.CustomNodeRequest("RUN_TESTS", "BUILD", 400L, List.of("CLONE")),
                    new DeploymentController.CustomNodeRequest("SECURITY_SCAN", "BUILD", 400L, List.of("CLONE")),
                    new DeploymentController.CustomNodeRequest("ACTIVATE_RELEASE", "DEPLOY", 200L, List.of("RUN_TESTS", "SECURITY_SCAN"))
            );

            DeploymentController.TriggerDeploymentRequest triggerReq = new DeploymentController.TriggerDeploymentRequest(
                    HEALTHY_PROJECT_ID,
                    "main",
                    "abc123def",
                    diamondDag);

            ResponseEntity<DeploymentController.TriggerDeploymentResponse> triggerResp = restTemplate.postForEntity(
                    "/api/v1/deployments",
                    triggerReq,
                    DeploymentController.TriggerDeploymentResponse.class);

            assertEquals(HttpStatus.ACCEPTED, triggerResp.getStatusCode());
            assertNotNull(triggerResp.getBody());
            assertEquals(800L, triggerResp.getBody().criticalPathMs());

            UUID deploymentId = triggerResp.getBody().deploymentId();
            UUID dagRunId = triggerResp.getBody().dagRunId();

            assertTrue(parallelBranchesConfirmed.await(10, TimeUnit.SECONDS),
                    "RUN_TESTS and SECURITY_SCAN must execute concurrently");

            DeploymentEntity finalDeployment = awaitTerminalDeployment(deploymentId, Duration.ofSeconds(10));
            assertEquals("SUCCEEDED", finalDeployment.getStatus());

            DagRunEntity finalRun = dagRunRepository.findById(dagRunId).orElseThrow();
            assertEquals("SUCCEEDED", finalRun.getStatus());

            List<DagNodeEntity> finalNodes = dagNodeRepository.findByDagRunIdOrderByNodeKeyAsc(dagRunId);
            assertEquals(4, finalNodes.size());
            for (DagNodeEntity node : finalNodes) {
                assertEquals("SUCCEEDED", node.getStatus(), "Node " + node.getNodeKey() + " should succeed");
                assertEquals(1L, node.getFencingToken());
                assertEquals(1, node.getAttempt());
            }

            assertTrue(leaseManager.findAllActiveLeaseKeys().isEmpty(),
                    "Zero orphan Redis leases may remain after completion");
        }
    }

    private static Consumer<TestWorkerSession> handleTaskWithBarrier(
            CountDownLatch barrier,
            CountDownLatch confirmed) {
        return session -> Thread.startVirtualThread(() -> {
            TaskAssignment task = session.assignment();
            String nodeKey = task.getNodeKey();
            if ("RUN_TESTS".equals(nodeKey) || "SECURITY_SCAN".equals(nodeKey)) {
                barrier.countDown();
                try {
                    assertTrue(barrier.await(5, TimeUnit.SECONDS),
                            "Parallel sibling branch did not start concurrently for " + nodeKey);
                    confirmed.countDown();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }

            session.send(WorkerMessage.newBuilder()
                    .setWorkerId(session.workerId())
                    .setTraceId(task.getTraceId())
                    .setSentAtEpochMillis(System.currentTimeMillis())
                    .setLogChunk(LogChunk.newBuilder()
                            .setDeploymentId(task.getDeploymentId())
                            .setDagRunId(task.getDagRunId())
                            .setNodeId(task.getNodeId())
                            .setFencingToken(task.getFencingToken())
                            .setSequence(1L)
                            .setStream(LogStream.LOG_STREAM_STDOUT)
                            .setLine("Completed " + nodeKey)
                            .setTimestampEpochMillis(System.currentTimeMillis())
                            .build())
                    .build());

            session.send(WorkerMessage.newBuilder()
                    .setWorkerId(session.workerId())
                    .setTraceId(task.getTraceId())
                    .setSentAtEpochMillis(System.currentTimeMillis())
                    .setStepResult(StepResult.newBuilder()
                            .setDeploymentId(task.getDeploymentId())
                            .setDagRunId(task.getDagRunId())
                            .setNodeId(task.getNodeId())
                            .setFencingToken(task.getFencingToken())
                            .setAttempt(task.getAttempt())
                            .setStatus(StepStatus.STEP_STATUS_SUCCEEDED)
                            .setExitCode(0)
                            .setSummary(nodeKey + " ok")
                            .putAllOutputs("ACTIVATE_RELEASE".equals(nodeKey)
                                    ? Map.of("activeUrl", "https://spring-demo-healthy.cloudforge.local")
                                    : Map.of())
                            .build())
                    .build());
        });
    }

    private DeploymentEntity awaitTerminalDeployment(UUID deploymentId, Duration timeout) throws InterruptedException {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            DeploymentEntity entity = deploymentRepository.findById(deploymentId).orElseThrow();
            if (entity.getStatusEnum().isTerminal()) {
                return entity;
            }
            Thread.sleep(50);
        }
        return deploymentRepository.findById(deploymentId).orElseThrow();
    }

    record TestWorkerSession(String workerId, TaskAssignment assignment, Consumer<WorkerMessage> sender) {
        void send(WorkerMessage message) {
            sender.accept(message);
        }
    }

    private static TestWorkerHandle connectTestWorker(
            String workerId,
            int port,
            CountDownLatch registeredLatch,
            Consumer<TestWorkerSession> onTask) {
        ManagedChannel channel = Grpc.newChannelBuilderForAddress("localhost", port, InsecureChannelCredentials.create())
                .build();
        WorkerOrchestratorGrpc.WorkerOrchestratorStub stub = WorkerOrchestratorGrpc.newStub(channel);
        Object sendLock = new Object();
        AtomicReference<StreamObserver<WorkerMessage>> outboundRef = new AtomicReference<>();

        Consumer<WorkerMessage> safeSend = msg -> {
            synchronized (sendLock) {
                StreamObserver<WorkerMessage> obs = outboundRef.get();
                if (obs != null) {
                    obs.onNext(msg);
                }
            }
        };

        StreamObserver<WorkerMessage> outbound = stub.connectWorker(new StreamObserver<>() {
            @Override
            public void onNext(ControlPlaneMessage value) {
                if (value.hasRegistrationAck()) {
                    registeredLatch.countDown();
                } else if (value.hasTaskAssignment()) {
                    onTask.accept(new TestWorkerSession(workerId, value.getTaskAssignment(), safeSend));
                }
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onCompleted() {
            }
        });
        outboundRef.set(outbound);

        safeSend.accept(WorkerMessage.newBuilder()
                .setWorkerId(workerId)
                .setTraceId(UUID.randomUUID().toString())
                .setSentAtEpochMillis(System.currentTimeMillis())
                .setRegistration(WorkerRegistration.newBuilder()
                        .setWorkerId(workerId)
                        .setHostname("test-host")
                        .setMaxConcurrentTasks(8)
                        .addAllSupportedStepTypes(List.of(StepType.STEP_TYPE_BUILD, StepType.STEP_TYPE_DEPLOY, StepType.STEP_TYPE_PROBE))
                        .build())
                .build());

        return new TestWorkerHandle(channel, outboundRef, sendLock);
    }

    private record TestWorkerHandle(
            ManagedChannel channel,
            AtomicReference<StreamObserver<WorkerMessage>> outboundRef,
            Object sendLock) implements AutoCloseable {
        @Override
        public void close() {
            synchronized (sendLock) {
                StreamObserver<WorkerMessage> obs = outboundRef.getAndSet(null);
                if (obs != null) {
                    try {
                        obs.onCompleted();
                    } catch (Exception ignored) {
                    }
                }
            }
            channel.shutdownNow();
        }
    }
}
