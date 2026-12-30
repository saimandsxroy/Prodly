package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.controlplane.AbstractIntegrationTest;
import com.cloudforge.controlplane.api.DeploymentController;
import com.cloudforge.controlplane.api.ProjectController;
import com.cloudforge.controlplane.domain.DagNodeEntity;
import com.cloudforge.controlplane.domain.DeploymentConfigEntity;
import com.cloudforge.controlplane.domain.DeploymentEntity;
import com.cloudforge.controlplane.grpc.ControlPlaneGrpcServer;
import com.cloudforge.controlplane.repository.DagNodeRepository;
import com.cloudforge.controlplane.repository.DeploymentConfigRepository;
import com.cloudforge.controlplane.repository.DeploymentRepository;
import com.cloudforge.controlplane.streaming.DeploymentEventPublisher;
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
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "cloudforge.orchestrator.max-attempts=2",
        "cloudforge.orchestrator.base-retry-delay-ms=50",
        "cloudforge.orchestrator.max-retry-delay-ms=100"
})
class AutoRollbackIntegrationTest extends AbstractIntegrationTest {

    private static final UUID HEALTHY_PROJECT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");

    @Autowired
    private ControlPlaneGrpcServer grpcServer;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private DeploymentRepository deploymentRepository;

    @Autowired
    private DagNodeRepository dagNodeRepository;

    @Autowired
    private DeploymentConfigRepository configRepository;

    @Autowired
    private RedisMessageListenerContainer redisListenerContainer;

    @Test
    void automaticallyRollsBackToPreviousHealthyReleaseAndRedactsPersistedLogs() throws Exception {
        CountDownLatch workerRegistered = new CountDownLatch(1);
        AtomicBoolean failHealthChecks = new AtomicBoolean(false);
        AtomicReference<TaskAssignment> capturedRollbackTask = new AtomicReference<>();
        List<String> redisEvents = new CopyOnWriteArrayList<>();

        MessageListener listener = (message, pattern) ->
                redisEvents.add(new String(message.getBody(), StandardCharsets.UTF_8));
        redisListenerContainer.addMessageListener(
                listener, new PatternTopic(DeploymentEventPublisher.CHANNEL_PREFIX + "*"));

        ManagedChannel channel = Grpc.newChannelBuilderForAddress(
                        "localhost", grpcServer.getBoundPort(), InsecureChannelCredentials.create())
                .build();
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

        try {
            StreamObserver<WorkerMessage> outbound = WorkerOrchestratorGrpc.newStub(channel)
                    .connectWorker(new StreamObserver<>() {
                        @Override
                        public void onNext(ControlPlaneMessage msg) {
                            if (msg.hasRegistrationAck()) {
                                workerRegistered.countDown();
                            } else if (msg.hasTaskAssignment()) {
                                TaskAssignment task = msg.getTaskAssignment();
                                Thread.startVirtualThread(() -> handleTask(
                                        task, failHealthChecks.get(), capturedRollbackTask, safeSend));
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
                    .setWorkerId("worker-rollback-1")
                    .setTraceId(UUID.randomUUID().toString())
                    .setSentAtEpochMillis(System.currentTimeMillis())
                    .setRegistration(WorkerRegistration.newBuilder()
                            .setWorkerId("worker-rollback-1")
                            .setHostname("rollback-test-host")
                            .setMaxConcurrentTasks(4)
                            .addAllSupportedStepTypes(List.of(
                                    StepType.STEP_TYPE_BUILD,
                                    StepType.STEP_TYPE_DEPLOY,
                                    StepType.STEP_TYPE_PROBE,
                                    StepType.STEP_TYPE_ROLLBACK))
                            .build())
                    .build());
            assertTrue(workerRegistered.await(5, TimeUnit.SECONDS));

            List<DeploymentController.CustomNodeRequest> releaseDag = List.of(
                    new DeploymentController.CustomNodeRequest("BUILD_IMAGE", "BUILD", 200L, List.of()),
                    new DeploymentController.CustomNodeRequest("DEPLOY_K8S", "DEPLOY", 200L, List.of("BUILD_IMAGE")),
                    new DeploymentController.CustomNodeRequest("HEALTH_CHECK", "PROBE", 200L, List.of("DEPLOY_K8S")),
                    new DeploymentController.CustomNodeRequest("ACTIVATE_RELEASE", "DEPLOY", 100L, List.of("HEALTH_CHECK"))
            );

            // 1. Deploy v1 -> SUCCEEDED
            ResponseEntity<DeploymentController.TriggerDeploymentResponse> v1Resp = restTemplate.postForEntity(
                    "/api/v1/deployments",
                    new DeploymentController.TriggerDeploymentRequest(HEALTHY_PROJECT_ID, "main", "commitv1", releaseDag),
                    DeploymentController.TriggerDeploymentResponse.class);
            assertEquals(HttpStatus.ACCEPTED, v1Resp.getStatusCode());
            UUID v1Id = v1Resp.getBody().deploymentId();

            DeploymentEntity v1Final = awaitTerminalDeployment(v1Id, Duration.ofSeconds(10));
            assertEquals("SUCCEEDED", v1Final.getStatus());
            assertNotNull(v1Final.getImageTag());
            assertTrue(v1Final.getImageTag().contains("commitv1"));

            // 2. Update project config with encrypted secret for v2
            ResponseEntity<ProjectController.ProjectConfigResponse> cfgResp = restTemplate.exchange(
                    "/api/v1/projects/" + HEALTHY_PROJECT_ID + "/config",
                    HttpMethod.PUT,
                    new HttpEntity<>(new ProjectController.UpdateProjectConfigRequest(
                            Map.of("APP_VERSION", "v2", "API_SECRET", "super-secret-value-99"),
                            null,
                            8080,
                            "/health")),
                    ProjectController.ProjectConfigResponse.class);
            assertEquals(HttpStatus.OK, cfgResp.getStatusCode());
            assertTrue(cfgResp.getBody().encryptedAtRest());

            DeploymentConfigEntity persistedProjectCfg = configRepository
                    .findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(HEALTHY_PROJECT_ID)
                    .orElseThrow();
            assertTrue(persistedProjectCfg.getEnvVarsEncrypted().startsWith("enc:v1:"));
            assertFalse(persistedProjectCfg.getEnvVarsEncrypted().contains("super-secret-value-99"));

            // 3. Deploy v2 with HEALTH_CHECK failure -> triggers automatic rollback to v1
            failHealthChecks.set(true);
            ResponseEntity<DeploymentController.TriggerDeploymentResponse> v2Resp = restTemplate.postForEntity(
                    "/api/v1/deployments",
                    new DeploymentController.TriggerDeploymentRequest(HEALTHY_PROJECT_ID, "main", "commitv2", releaseDag),
                    DeploymentController.TriggerDeploymentResponse.class);
            assertEquals(HttpStatus.ACCEPTED, v2Resp.getStatusCode());
            UUID v2Id = v2Resp.getBody().deploymentId();
            UUID v2RunId = v2Resp.getBody().dagRunId();

            DeploymentEntity v2Final = awaitTerminalDeployment(v2Id, Duration.ofSeconds(15));
            assertEquals("ROLLED_BACK", v2Final.getStatus());
            assertEquals(v1Id, v2Final.getRollbackTargetDeploymentId());
            assertEquals(v1Final.getImageTag(), v2Final.getPreviousImageTag());
            assertEquals(v1Final.getImageTag(), v2Final.getImageTag());
            assertEquals(v1Final.getActiveUrl(), v2Final.getActiveUrl());

            TaskAssignment rollbackAssignment = capturedRollbackTask.get();
            assertNotNull(rollbackAssignment, "ROLLBACK TaskAssignment must be dispatched");
            assertEquals(StepType.STEP_TYPE_ROLLBACK, rollbackAssignment.getStepType());
            assertEquals(v1Final.getImageTag(), rollbackAssignment.getImageTag());
            assertTrue(rollbackAssignment.getFencingToken() >= 1L);
            assertEquals("v1", rollbackAssignment.getEnvConfigMap().get("APP_VERSION"));
            assertFalse(rollbackAssignment.getEnvConfigMap().containsKey("API_SECRET"));

            List<DagNodeEntity> v2Nodes = dagNodeRepository.findByDagRunIdOrderByNodeKeyAsc(v2RunId);
            DagNodeEntity rollbackNode = v2Nodes.stream()
                    .filter(n -> "ROLLBACK".equals(n.getNodeKey()))
                    .findFirst()
                    .orElseThrow();
            assertEquals("SUCCEEDED", rollbackNode.getStatus());
            assertEquals(1L, rollbackNode.getFencingToken());

            assertTrue(redisEvents.stream().anyMatch(e -> e.contains("\"DEPLOYMENT_ROLLING_BACK\"")),
                    "Must emit DEPLOYMENT_ROLLING_BACK event");
            assertTrue(redisEvents.stream().anyMatch(e -> e.contains("\"DEPLOYMENT_ROLLED_BACK\"")),
                    "Must emit DEPLOYMENT_ROLLED_BACK event");

            // 4. Verify sanitized logs persisted in deployment_logs via REST API
            List<DeploymentController.DeploymentLogView> logs = awaitLogs(v2Id, Duration.ofSeconds(5));
            assertFalse(logs.isEmpty());
            assertTrue(logs.stream().noneMatch(l -> l.message().contains("super-secret-value-99")),
                    "Raw secret must never be persisted in deployment_logs");
            assertTrue(logs.stream().anyMatch(l -> l.message().contains("[REDACTED]")),
                    "Sanitized log must contain [REDACTED]");
        } finally {
            redisListenerContainer.removeMessageListener(listener);
            channel.shutdownNow();
        }
    }

    private static void handleTask(
            TaskAssignment task,
            boolean shouldFailHealthCheck,
            AtomicReference<TaskAssignment> capturedRollbackTask,
            Consumer<WorkerMessage> safeSend) {
        String nodeKey = task.getNodeKey();
        if ("ROLLBACK".equals(nodeKey)) {
            capturedRollbackTask.set(task);
        }

        safeSend.accept(WorkerMessage.newBuilder()
                .setWorkerId("worker-rollback-1")
                .setTraceId(task.getTraceId())
                .setSentAtEpochMillis(System.currentTimeMillis())
                .setLogChunk(LogChunk.newBuilder()
                        .setDeploymentId(task.getDeploymentId())
                        .setDagRunId(task.getDagRunId())
                        .setNodeId(task.getNodeId())
                        .setFencingToken(task.getFencingToken())
                        .setSequence(1L)
                        .setStream(LogStream.LOG_STREAM_STDOUT)
                        .setLine("[" + nodeKey + "] API_SECRET=super-secret-value-99 executing")
                        .setTimestampEpochMillis(System.currentTimeMillis())
                        .build())
                .build());

        if ("HEALTH_CHECK".equals(nodeKey) && shouldFailHealthCheck) {
            safeSend.accept(WorkerMessage.newBuilder()
                    .setWorkerId("worker-rollback-1")
                    .setTraceId(task.getTraceId())
                    .setSentAtEpochMillis(System.currentTimeMillis())
                    .setStepResult(StepResult.newBuilder()
                            .setDeploymentId(task.getDeploymentId())
                            .setDagRunId(task.getDagRunId())
                            .setNodeId(task.getNodeId())
                            .setFencingToken(task.getFencingToken())
                            .setAttempt(task.getAttempt())
                            .setStatus(StepStatus.STEP_STATUS_FAILED)
                            .setExitCode(1)
                            .setErrorMessage("HTTP probe /health returned 503 Service Unavailable")
                            .build())
                    .build());
            return;
        }

        Map<String, String> outputs = switch (nodeKey) {
            case "DEPLOY_K8S", "ACTIVATE_RELEASE", "ROLLBACK" -> Map.of(
                    "active_url", "http://spring-demo-healthy.127.0.0.1.sslip.io:8088",
                    "image_tag", task.getImageTag());
            default -> Map.of("image_tag", task.getImageTag());
        };

        safeSend.accept(WorkerMessage.newBuilder()
                .setWorkerId("worker-rollback-1")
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
                        .setSummary(nodeKey + " succeeded")
                        .putAllOutputs(outputs)
                        .build())
                .build());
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

    private List<DeploymentController.DeploymentLogView> awaitLogs(UUID deploymentId, Duration timeout)
            throws InterruptedException {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            ResponseEntity<DeploymentController.DeploymentLogView[]> resp = restTemplate.getForEntity(
                    "/api/v1/deployments/" + deploymentId + "/logs",
                    DeploymentController.DeploymentLogView[].class);
            if (resp.getStatusCode() == HttpStatus.OK && resp.getBody() != null && resp.getBody().length > 0) {
                return Arrays.asList(resp.getBody());
            }
            Thread.sleep(50);
        }
        return List.of();
    }
}
