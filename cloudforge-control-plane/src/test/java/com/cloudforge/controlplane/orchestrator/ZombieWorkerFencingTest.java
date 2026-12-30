package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.controlplane.AbstractIntegrationTest;
import com.cloudforge.controlplane.domain.DagNodeEntity;
import com.cloudforge.controlplane.domain.DeploymentEntity;
import com.cloudforge.controlplane.domain.NodeStatus;
import com.cloudforge.controlplane.grpc.ControlPlaneGrpcServer;
import com.cloudforge.controlplane.lease.RedisLeaseManager;
import com.cloudforge.controlplane.repository.DagNodeRepository;
import com.cloudforge.controlplane.repository.DeploymentRepository;
import com.cloudforge.proto.orchestrator.v1.ControlPlaneMessage;
import com.cloudforge.proto.orchestrator.v1.Heartbeat;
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
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "cloudforge.orchestrator.lease-ttl-ms=1200",
        "cloudforge.orchestrator.heartbeat-timeout-ms=1200",
        "cloudforge.orchestrator.watchdog-interval-ms=250"
})
class ZombieWorkerFencingTest extends AbstractIntegrationTest {

    private static final UUID HEALTHY_PROJECT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");

    @Autowired
    private ControlPlaneGrpcServer grpcServer;

    @Autowired
    private DagOrchestratorService orchestratorService;

    @Autowired
    private DagNodeRepository dagNodeRepository;

    @Autowired
    private DeploymentRepository deploymentRepository;

    @Autowired
    private RedisLeaseManager leaseManager;

    @Test
    void rejectsDelayedZombieStepResultAfterLeaseFailoverToHealthyWorker() throws Exception {
        CountDownLatch w1Registered = new CountDownLatch(1);
        CountDownLatch w1ReceivedTask = new CountDownLatch(1);
        AtomicReference<TaskAssignment> w1Task = new AtomicReference<>();

        CountDownLatch w2Registered = new CountDownLatch(1);
        CountDownLatch w2CompletedTask = new CountDownLatch(1);
        AtomicReference<TaskAssignment> w2Task = new AtomicReference<>();

        ManagedChannel ch1 = Grpc.newChannelBuilderForAddress("localhost", grpcServer.getBoundPort(), InsecureChannelCredentials.create())
                .build();
        ManagedChannel ch2 = Grpc.newChannelBuilderForAddress("localhost", grpcServer.getBoundPort(), InsecureChannelCredentials.create())
                .build();
        ScheduledExecutorService w2HeartbeatExec = Executors.newSingleThreadScheduledExecutor();

        try {
            // 1. Connect only worker-1 first so ConsistentHashRing deterministically routes to worker-1 (fencing_token = 1)
            StreamObserver<WorkerMessage> w1Outbound = WorkerOrchestratorGrpc.newStub(ch1)
                    .connectWorker(new StreamObserver<>() {
                        @Override
                        public void onNext(ControlPlaneMessage msg) {
                            if (msg.hasRegistrationAck()) {
                                w1Registered.countDown();
                            } else if (msg.hasTaskAssignment()) {
                                // Zombie worker stalls: capture assignment and withhold heartbeat + StepResult
                                w1Task.set(msg.getTaskAssignment());
                                w1ReceivedTask.countDown();
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                        }

                        @Override
                        public void onCompleted() {
                        }
                    });

            w1Outbound.onNext(registrationMessage("worker-1"));
            assertTrue(w1Registered.await(5, TimeUnit.SECONDS));

            // 2. Trigger single-node deployment
            DagOrchestratorService.TriggerDeploymentResult deployment = orchestratorService.triggerDeployment(
                    HEALTHY_PROJECT_ID,
                    "main",
                    "zombie123",
                    List.of(new DagPipelineDefinition.NodeSpec("BUILD_IMAGE", "BUILD", 500L, List.of())));

            assertTrue(w1ReceivedTask.await(5, TimeUnit.SECONDS));
            TaskAssignment firstAssignment = w1Task.get();
            assertNotNull(firstAssignment);
            assertEquals(1L, firstAssignment.getFencingToken());
            UUID nodeId = UUID.fromString(firstAssignment.getNodeId());

            // 3. Connect healthy worker-2 while worker-1 stalls past 1200ms lease & heartbeat timeout
            Object w2Lock = new Object();
            AtomicReference<StreamObserver<WorkerMessage>> w2ObsRef = new AtomicReference<>();
            StreamObserver<WorkerMessage> w2Outbound = WorkerOrchestratorGrpc.newStub(ch2)
                    .connectWorker(new StreamObserver<>() {
                        @Override
                        public void onNext(ControlPlaneMessage msg) {
                            if (msg.hasRegistrationAck()) {
                                w2Registered.countDown();
                            } else if (msg.hasTaskAssignment()) {
                                TaskAssignment task = msg.getTaskAssignment();
                                w2Task.set(task);
                                Thread.startVirtualThread(() -> {
                                    synchronized (w2Lock) {
                                        w2ObsRef.get().onNext(WorkerMessage.newBuilder()
                                                .setWorkerId("worker-2")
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
                                                        .setSummary("Completed cleanly by worker-2")
                                                        .build())
                                                .build());
                                    }
                                    w2CompletedTask.countDown();
                                });
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                        }

                        @Override
                        public void onCompleted() {
                        }
                    });
            w2ObsRef.set(w2Outbound);
            synchronized (w2Lock) {
                w2Outbound.onNext(registrationMessage("worker-2"));
            }
            assertTrue(w2Registered.await(5, TimeUnit.SECONDS));

            // Keep healthy worker-2 sending periodic heartbeats while zombie worker-1 stalls
            w2HeartbeatExec.scheduleAtFixedRate(() -> {
                StreamObserver<WorkerMessage> obs = w2ObsRef.get();
                if (obs != null) {
                    synchronized (w2Lock) {
                        obs.onNext(WorkerMessage.newBuilder()
                                .setWorkerId("worker-2")
                                .setTraceId(UUID.randomUUID().toString())
                                .setSentAtEpochMillis(System.currentTimeMillis())
                                .setHeartbeat(Heartbeat.newBuilder()
                                        .setWorkerId("worker-2")
                                        .setActiveTasks(w2Task.get() != null ? 1 : 0)
                                        .build())
                                .build());
                    }
                }
            }, 250L, 250L, TimeUnit.MILLISECONDS);

            // 4. Wait for watchdog failover -> worker-2 claims fencing_token = 2 -> SUCCEEDED
            assertTrue(w2CompletedTask.await(10, TimeUnit.SECONDS),
                    "Watchdog should fail over stalled worker-1 task to worker-2");
            TaskAssignment secondAssignment = w2Task.get();
            assertNotNull(secondAssignment);
            assertEquals(2L, secondAssignment.getFencingToken());

            DeploymentEntity finalDeployment = awaitTerminalDeployment(deployment.deploymentId(), Duration.ofSeconds(5));
            assertEquals("SUCCEEDED", finalDeployment.getStatus());

            // 5. Zombie worker-1 wakes up and sends delayed StepResult(FAILED, fencing_token = 1)
            StepResult staleZombieResult = StepResult.newBuilder()
                    .setDeploymentId(firstAssignment.getDeploymentId())
                    .setDagRunId(firstAssignment.getDagRunId())
                    .setNodeId(firstAssignment.getNodeId())
                    .setFencingToken(1L)
                    .setAttempt(1)
                    .setStatus(StepStatus.STEP_STATUS_FAILED)
                    .setExitCode(1)
                    .setErrorMessage("Delayed failure from zombie worker-1")
                    .build();

            // Verify both orchestrator handler and direct conditional SQL guard reject fencing_token = 1
            orchestratorService.handleStepResult("worker-1", staleZombieResult);
            int affectedRows = dagNodeRepository.updateStatusWithFencingGuard(
                    nodeId, 1L, NodeStatus.FAILED, Instant.now());
            assertEquals(0, affectedRows, "Stale fencing_token = 1 must modify 0 rows");

            DagNodeEntity finalNode = dagNodeRepository.findById(nodeId).orElseThrow();
            assertEquals("SUCCEEDED", finalNode.getStatus());
            assertEquals(2L, finalNode.getFencingToken());
            assertEquals("worker-2", finalNode.getAssignedWorkerId());
            assertTrue(leaseManager.findAllActiveLeaseKeys().isEmpty());
        } finally {
            w2HeartbeatExec.shutdownNow();
            ch1.shutdownNow();
            ch2.shutdownNow();
        }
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

    private static WorkerMessage registrationMessage(String workerId) {
        return WorkerMessage.newBuilder()
                .setWorkerId(workerId)
                .setTraceId(UUID.randomUUID().toString())
                .setSentAtEpochMillis(System.currentTimeMillis())
                .setRegistration(WorkerRegistration.newBuilder()
                        .setWorkerId(workerId)
                        .setHostname("zombie-test-host")
                        .setMaxConcurrentTasks(4)
                        .addAllSupportedStepTypes(List.of(StepType.STEP_TYPE_BUILD, StepType.STEP_TYPE_DEPLOY, StepType.STEP_TYPE_PROBE))
                        .build())
                .build();
    }
}
