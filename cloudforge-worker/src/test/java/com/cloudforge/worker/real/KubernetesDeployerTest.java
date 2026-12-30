package com.cloudforge.worker.real;

import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.networking.v1.Ingress;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.Test;

import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnableKubernetesMockClient(crud = true)
class KubernetesDeployerTest {

    KubernetesClient client;

    @Test
    void createsSecretDeploymentServiceIngressAndPerformsRollback() {
        KubernetesDeployer deployer = new KubernetesDeployer(
                client,
                HttpClient.newHttpClient(),
                3L,
                "127.0.0.1.sslip.io",
                8088);

        List<String> deployLogs = new ArrayList<>();
        StepExecutionBackend.ExecutionOutcome deployOutcome = deployer.deploy(
                new KubernetesDeployer.DeployRequest(
                        "cloudforge-apps",
                        "spring-demo-healthy",
                        "dep-v1",
                        "localhost:5000/spring-demo-healthy:v1",
                        8080,
                        "/health",
                        Map.of("APP_VERSION", "v1", "API_SECRET", "s3cr3t"),
                        "127.0.0.1.sslip.io",
                        8088),
                (stream, line) -> deployLogs.add(line));

        assertTrue(deployOutcome.succeeded());
        assertEquals("http://spring-demo-healthy.127.0.0.1.sslip.io:8088", deployOutcome.outputs().get("active_url"));

        Secret v1Secret = client.secrets().inNamespace("cloudforge-apps").withName("spring-demo-healthy-env").get();
        assertNotNull(v1Secret);
        assertEquals(
                "v1",
                new String(Base64.getDecoder().decode(v1Secret.getData().get("APP_VERSION")), StandardCharsets.UTF_8));

        Deployment v1Deployment = client.apps().deployments().inNamespace("cloudforge-apps")
                .withName("spring-demo-healthy").get();
        assertNotNull(v1Deployment);
        assertEquals("localhost:5000/spring-demo-healthy:v1",
                v1Deployment.getSpec().getTemplate().getSpec().getContainers().getFirst().getImage());
        assertEquals("/health",
                v1Deployment.getSpec().getTemplate().getSpec().getContainers().getFirst()
                        .getReadinessProbe().getHttpGet().getPath());
        assertEquals("100m",
                v1Deployment.getSpec().getTemplate().getSpec().getContainers().getFirst()
                        .getResources().getRequests().get("cpu").toString());
        assertEquals("256Mi",
                v1Deployment.getSpec().getTemplate().getSpec().getContainers().getFirst()
                        .getResources().getLimits().get("memory").toString());

        Service svc = client.services().inNamespace("cloudforge-apps").withName("spring-demo-healthy").get();
        assertNotNull(svc);
        assertEquals(80, svc.getSpec().getPorts().getFirst().getPort());
        assertEquals(8080, svc.getSpec().getPorts().getFirst().getTargetPort().getIntVal());

        Ingress ingress = client.network().v1().ingresses().inNamespace("cloudforge-apps")
                .withName("spring-demo-healthy").get();
        assertNotNull(ingress);
        assertEquals("traefik", ingress.getSpec().getIngressClassName());
        assertEquals("spring-demo-healthy.127.0.0.1.sslip.io",
                ingress.getSpec().getRules().getFirst().getHost());

        // Advance deployment to v2
        deployer.deploy(
                new KubernetesDeployer.DeployRequest(
                        "cloudforge-apps",
                        "spring-demo-healthy",
                        "dep-v2",
                        "localhost:5000/spring-demo-healthy:v2",
                        8080,
                        "/health",
                        Map.of("APP_VERSION", "v2"),
                        "127.0.0.1.sslip.io",
                        8088),
                (stream, line) -> {});

        // Simulate a Ready pod for the rollback deployment
        Pod readyRollbackPod = new PodBuilder()
                .withNewMetadata()
                .withName("spring-demo-healthy-rollback-pod")
                .withNamespace("cloudforge-apps")
                .addToLabels("app", "spring-demo-healthy")
                .addToLabels("cloudforge.io/deployment-id", "dep-v2")
                .endMetadata()
                .withNewStatus()
                .addNewCondition()
                .withType("Ready")
                .withStatus("True")
                .endCondition()
                .endStatus()
                .build();
        client.pods().inNamespace("cloudforge-apps").resource(readyRollbackPod).create();

        List<String> rollbackLogs = new ArrayList<>();
        StepExecutionBackend.ExecutionOutcome rollbackOutcome = deployer.rollback(
                new KubernetesDeployer.RollbackRequest(
                        "cloudforge-apps",
                        "spring-demo-healthy",
                        "dep-v2",
                        "dep-v1",
                        "localhost:5000/spring-demo-healthy:v1",
                        8080,
                        "/health",
                        Map.of("APP_VERSION", "v1"),
                        "127.0.0.1.sslip.io",
                        8088),
                (stream, line) -> rollbackLogs.add(line));

        assertTrue(rollbackOutcome.succeeded());

        Deployment rolledBackDep = client.apps().deployments().inNamespace("cloudforge-apps")
                .withName("spring-demo-healthy").get();
        assertEquals("localhost:5000/spring-demo-healthy:v1",
                rolledBackDep.getSpec().getTemplate().getSpec().getContainers().getFirst().getImage());

        Secret restoredSecret = client.secrets().inNamespace("cloudforge-apps")
                .withName("spring-demo-healthy-env").get();
        assertEquals(
                "v1",
                new String(Base64.getDecoder().decode(restoredSecret.getData().get("APP_VERSION")), StandardCharsets.UTF_8));
        assertTrue(rollbackLogs.stream().anyMatch(l -> l.contains("localhost:5000/spring-demo-healthy:v1")));
    }

    @Test
    void detectsCrashLoopBackOffAndFailsHealthCheck() {
        KubernetesDeployer deployer = new KubernetesDeployer(
                client,
                HttpClient.newHttpClient(),
                2L,
                "127.0.0.1.sslip.io",
                8088);

        Pod crashingPod = new PodBuilder()
                .withNewMetadata()
                .withName("spring-demo-broken-db-pod")
                .withNamespace("cloudforge-apps")
                .addToLabels("app", "spring-demo-broken-db")
                .addToLabels("cloudforge.io/deployment-id", "dep-crash")
                .endMetadata()
                .withNewStatus()
                .addNewContainerStatus()
                .withName("spring-demo-broken-db")
                .withReady(false)
                .withNewState()
                .withNewWaiting()
                .withReason("CrashLoopBackOff")
                .withMessage("back-off 10s restarting failed container")
                .endWaiting()
                .endState()
                .endContainerStatus()
                .endStatus()
                .build();
        client.pods().inNamespace("cloudforge-apps").resource(crashingPod).create();

        List<String> logs = new ArrayList<>();
        StepExecutionBackend.ExecutionOutcome outcome = deployer.waitForReadyAndProbe(
                new KubernetesDeployer.HealthCheckRequest(
                        "cloudforge-apps",
                        "spring-demo-broken-db",
                        "dep-crash",
                        "http://spring-demo-broken-db.127.0.0.1.sslip.io:8088",
                        "/health",
                        200,
                        Map.of()),
                (stream, line) -> logs.add(line));

        assertTrue(!outcome.succeeded());
        assertTrue(outcome.errorMessage().contains("CrashLoopBackOff"));
        assertTrue(logs.stream().anyMatch(l -> l.contains("CrashLoopBackOff")));
    }
}
