package com.cloudforge.worker.real;

import com.cloudforge.fluxcore.security.LogSanitizer;
import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend.ExecutionOutcome;
import com.cloudforge.worker.step.StepExecutionBackend.LogEmitter;
import io.fabric8.kubernetes.api.model.ContainerStateTerminated;
import io.fabric8.kubernetes.api.model.ContainerStateWaiting;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.NamespaceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodCondition;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.Ingress;
import io.fabric8.kubernetes.api.model.networking.v1.IngressBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Programmatic Fabric8 Kubernetes Client deployer handling Namespace, Secret, Deployment,
 * ClusterIP Service, Traefik Ingress, pod log tailing + HTTP readiness probes, and Rollback.
 */
@Component
@ConditionalOnProperty(name = "cloudforge.worker.execution-mode", havingValue = "REAL")
public class KubernetesDeployer {

    private static final Set<String> FAILING_WAIT_REASONS = Set.of(
            "CrashLoopBackOff",
            "ErrImagePull",
            "ImagePullBackOff",
            "CreateContainerConfigError",
            "InvalidImageName",
            "RunContainerError");

    public record DeployRequest(
            String namespace,
            String projectName,
            String deploymentId,
            String imageTag,
            int containerPort,
            String healthCheckPath,
            Map<String, String> envConfig,
            String baseDomain,
            int ingressPort
    ) {
    }

    public record HealthCheckRequest(
            String namespace,
            String projectName,
            String deploymentId,
            String targetUrl,
            String healthCheckPath,
            int expectedHttpStatus,
            Map<String, String> envConfig
    ) {
    }

    public record RollbackRequest(
            String namespace,
            String projectName,
            String deploymentId,
            String targetDeploymentId,
            String previousImageTag,
            int containerPort,
            String healthCheckPath,
            Map<String, String> previousEnvConfig,
            String baseDomain,
            int ingressPort
    ) {
    }

    private final KubernetesClient client;
    private final HttpClient httpClient;
    private final long healthCheckTimeoutSeconds;
    private final String defaultBaseDomain;
    private final int defaultIngressPort;

    @Autowired
    public KubernetesDeployer(
            KubernetesClient client,
            @Value("${cloudforge.worker.real.health-check-timeout-seconds:45}") long healthCheckTimeoutSeconds,
            @Value("${cloudforge.worker.real.base-domain:127.0.0.1.sslip.io}") String defaultBaseDomain,
            @Value("${cloudforge.worker.real.ingress-port:8088}") int defaultIngressPort) {
        this(
                client,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build(),
                healthCheckTimeoutSeconds,
                defaultBaseDomain,
                defaultIngressPort);
    }

    public KubernetesDeployer(
            KubernetesClient client,
            HttpClient httpClient,
            long healthCheckTimeoutSeconds,
            String defaultBaseDomain,
            int defaultIngressPort) {
        this.client = Objects.requireNonNull(client, "kubernetesClient must not be null");
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
        this.healthCheckTimeoutSeconds = Math.max(1L, healthCheckTimeoutSeconds);
        this.defaultBaseDomain = (defaultBaseDomain == null || defaultBaseDomain.isBlank())
                ? "127.0.0.1.sslip.io"
                : defaultBaseDomain.trim();
        this.defaultIngressPort = defaultIngressPort > 0 ? defaultIngressPort : 8088;
    }

    public ExecutionOutcome deploy(DeployRequest req, LogEmitter logEmitter) {
        String ns = nonBlankOr(req.namespace(), "cloudforge-apps");
        String app = sanitizeK8sName(req.projectName());
        String secretName = app + "-env";
        String baseDomain = nonBlankOr(req.baseDomain(), defaultBaseDomain);
        int ingressPort = req.ingressPort() > 0 ? req.ingressPort() : defaultIngressPort;
        int containerPort = req.containerPort() > 0 ? req.containerPort() : 8080;
        String healthPath = normalizePath(req.healthCheckPath());

        ensureNamespace(ns, logEmitter);
        upsertSecret(ns, secretName, app, req.deploymentId(), req.envConfig(), logEmitter);
        upsertDeployment(ns, app, secretName, req.deploymentId(), req.imageTag(), containerPort, healthPath, logEmitter);
        upsertService(ns, app, containerPort, logEmitter);

        String host = app + "." + baseDomain;
        upsertIngress(ns, app, host, logEmitter);

        String activeUrl = "http://" + host + (ingressPort == 80 ? "" : ":" + ingressPort);
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[DEPLOY_K8S] Applied Secret, Deployment, Service, and Traefik Ingress -> " + activeUrl);

        Map<String, String> outputs = new LinkedHashMap<>();
        outputs.put("namespace", ns);
        outputs.put("image_tag", req.imageTag());
        outputs.put("imageTag", req.imageTag());
        outputs.put("active_url", activeUrl);
        outputs.put("activeUrl", activeUrl);
        outputs.put("ingress_host", host);
        return ExecutionOutcome.success("Deployed " + req.imageTag() + " to " + ns, outputs);
    }

    public ExecutionOutcome waitForReadyAndProbe(HealthCheckRequest req, LogEmitter logEmitter) {
        String ns = nonBlankOr(req.namespace(), "cloudforge-apps");
        String app = sanitizeK8sName(req.projectName());
        String healthPath = normalizePath(req.healthCheckPath());
        int expectedStatus = req.expectedHttpStatus() > 0 ? req.expectedHttpStatus() : 200;
        List<String> sensitiveValues = LogSanitizer.extractSensitiveValues(req.envConfig());

        Instant deadline = Instant.now().plusSeconds(healthCheckTimeoutSeconds);
        String lastFailureReason = "Pod readiness deadline (" + healthCheckTimeoutSeconds + "s) exceeded";
        String latestPodName = null;
        int lastHttpStatus = -1;

        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[HEALTH_CHECK] Watching Kubernetes pod readiness in namespace=" + ns
                        + " app=" + app + " timeout=" + healthCheckTimeoutSeconds + "s");

        while (Instant.now().isBefore(deadline)) {
            if (Thread.currentThread().isInterrupted()) {
                return ExecutionOutcome.failure(130, "Health check interrupted", Map.of());
            }

            List<Pod> pods = findMatchingPods(ns, app, req.deploymentId());
            if (!pods.isEmpty()) {
                Pod targetPod = pods.getFirst();
                latestPodName = targetPod.getMetadata() != null ? targetPod.getMetadata().getName() : null;

                String failingReason = detectContainerFailure(targetPod);
                if (failingReason != null) {
                    logEmitter.emit(LogStream.LOG_STREAM_STDERR,
                            "[HEALTH_CHECK] Pod " + latestPodName + " failed: " + failingReason);
                    tailAndEmitPodLogs(ns, latestPodName, 50, sensitiveValues, logEmitter);
                    return ExecutionOutcome.failure(1, "Pod " + latestPodName + " failed: " + failingReason, Map.of());
                }

                if (isPodReady(targetPod)) {
                    if (req.targetUrl() == null || req.targetUrl().isBlank()) {
                        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                                "[HEALTH_CHECK] Pod " + latestPodName + " is Ready");
                        return ExecutionOutcome.success("Pod " + latestPodName + " is Ready", Map.of("pod", latestPodName));
                    }

                    String probeUrl = stripTrailingSlash(req.targetUrl()) + healthPath;
                    try {
                        HttpRequest httpReq = HttpRequest.newBuilder()
                                .uri(URI.create(probeUrl))
                                .timeout(Duration.ofSeconds(3))
                                .GET()
                                .build();
                        HttpResponse<String> resp = httpClient.send(httpReq, HttpResponse.BodyHandlers.ofString());
                        lastHttpStatus = resp.statusCode();
                        if (lastHttpStatus == expectedStatus) {
                            logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                                    "[HEALTH_CHECK] Probe GET " + probeUrl + " -> HTTP " + lastHttpStatus + " OK");
                            return ExecutionOutcome.success(
                                    "Pod Ready and HTTP probe returned " + lastHttpStatus,
                                    Map.of("pod", latestPodName, "probe_url", probeUrl, "http_status", String.valueOf(lastHttpStatus)));
                        }
                        lastFailureReason = "HTTP probe " + probeUrl + " returned status " + lastHttpStatus
                                + " (expected " + expectedStatus + ")";
                    } catch (Exception ex) {
                        lastFailureReason = "HTTP probe " + probeUrl + " failed: " + ex.getMessage();
                    }
                } else {
                    lastFailureReason = "Pod " + latestPodName + " not Ready yet";
                }
            } else {
                lastFailureReason = "No pods found yet for app=" + app;
            }

            awaitQuietly(500L);
        }

        logEmitter.emit(LogStream.LOG_STREAM_STDERR, "[HEALTH_CHECK] Failed: " + lastFailureReason);
        if (latestPodName != null) {
            tailAndEmitPodLogs(ns, latestPodName, 50, sensitiveValues, logEmitter);
        }
        return ExecutionOutcome.failure(
                1,
                lastFailureReason,
                lastHttpStatus > 0 ? Map.of("http_status", String.valueOf(lastHttpStatus)) : Map.of());
    }

    public ExecutionOutcome confirmReleaseAvailable(
            String namespace,
            String projectName,
            String imageTag,
            String baseDomain,
            int ingressPort,
            LogEmitter logEmitter) {
        String ns = nonBlankOr(namespace, "cloudforge-apps");
        String app = sanitizeK8sName(projectName);
        String resolvedBaseDomain = nonBlankOr(baseDomain, defaultBaseDomain);
        int resolvedPort = ingressPort > 0 ? ingressPort : defaultIngressPort;

        Deployment deployment = client.apps().deployments().inNamespace(ns).withName(app).get();
        if (deployment == null) {
            return ExecutionOutcome.failure(1, "Deployment " + app + " not found in namespace " + ns, Map.of());
        }

        Integer available = deployment.getStatus() != null ? deployment.getStatus().getAvailableReplicas() : null;
        if (available != null && available < 1) {
            logEmitter.emit(LogStream.LOG_STREAM_STDERR,
                    "[ACTIVATE_RELEASE] Warning: availableReplicas=" + available + " for deployment " + app);
        }

        String host = app + "." + resolvedBaseDomain;
        String activeUrl = "http://" + host + (resolvedPort == 80 ? "" : ":" + resolvedPort);
        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[ACTIVATE_RELEASE] Release live at " + activeUrl + " (image=" + imageTag + ")");

        return ExecutionOutcome.success(
                "Release live at " + activeUrl,
                Map.of(
                        "active_url", activeUrl,
                        "activeUrl", activeUrl,
                        "image_tag", imageTag == null ? "" : imageTag,
                        "imageTag", imageTag == null ? "" : imageTag));
    }

    public ExecutionOutcome rollback(RollbackRequest req, LogEmitter logEmitter) {
        String ns = nonBlankOr(req.namespace(), "cloudforge-apps");
        String app = sanitizeK8sName(req.projectName());
        String secretName = app + "-env";
        String baseDomain = nonBlankOr(req.baseDomain(), defaultBaseDomain);
        int ingressPort = req.ingressPort() > 0 ? req.ingressPort() : defaultIngressPort;

        if (req.previousImageTag() == null || req.previousImageTag().isBlank()) {
            return ExecutionOutcome.failure(1, "previousImageTag is required for rollback", Map.of());
        }

        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[ROLLBACK] Restoring Secret '" + secretName + "' and patching Deployment '" + app
                        + "' back to image " + req.previousImageTag());

        ensureNamespace(ns, logEmitter);
        upsertSecret(ns, secretName, app, req.deploymentId(), req.previousEnvConfig(), logEmitter);

        Deployment existing = client.apps().deployments().inNamespace(ns).withName(app).get();
        if (existing == null) {
            return ExecutionOutcome.failure(1, "Cannot rollback: Deployment " + app + " does not exist in " + ns, Map.of());
        }

        client.apps().deployments().inNamespace(ns).withName(app).edit(dep -> new DeploymentBuilder(dep)
                .editMetadata()
                .addToLabels("cloudforge.io/deployment-id", req.deploymentId())
                .endMetadata()
                .editSpec()
                .editTemplate()
                .editMetadata()
                .addToLabels("cloudforge.io/deployment-id", req.deploymentId())
                .addToAnnotations("cloudforge.io/rollback-target", nonBlankOr(req.targetDeploymentId(), req.deploymentId()))
                .endMetadata()
                .editSpec()
                .editFirstContainer()
                .withImage(req.previousImageTag())
                .endContainer()
                .endSpec()
                .endTemplate()
                .endSpec()
                .build());

        Instant deadline = Instant.now().plusSeconds(healthCheckTimeoutSeconds);
        String readyPodName = null;
        while (Instant.now().isBefore(deadline)) {
            if (Thread.currentThread().isInterrupted()) {
                return ExecutionOutcome.failure(130, "Rollback wait interrupted", Map.of());
            }
            List<Pod> pods = findMatchingPods(ns, app, req.deploymentId());
            if (!pods.isEmpty()) {
                Pod candidate = pods.getFirst();
                String podName = candidate.getMetadata() != null ? candidate.getMetadata().getName() : "unknown";
                String failure = detectContainerFailure(candidate);
                if (failure != null) {
                    tailAndEmitPodLogs(ns, podName, 50, LogSanitizer.extractSensitiveValues(req.previousEnvConfig()), logEmitter);
                    return ExecutionOutcome.failure(1, "Rollback pod " + podName + " failed: " + failure, Map.of());
                }
                if (isPodReady(candidate)) {
                    readyPodName = podName;
                    break;
                }
            }
            awaitQuietly(500L);
        }

        if (readyPodName == null) {
            return ExecutionOutcome.failure(1, "Rollback pods did not become Ready within " + healthCheckTimeoutSeconds + "s", Map.of());
        }

        String host = app + "." + baseDomain;
        String activeUrl = "http://" + host + (ingressPort == 80 ? "" : ":" + ingressPort);

        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[ROLLBACK] Rollback pod " + readyPodName + " is Ready; restored " + req.previousImageTag());

        return ExecutionOutcome.success(
                "Rolled back to " + req.previousImageTag(),
                Map.of(
                        "pod", readyPodName,
                        "image_tag", req.previousImageTag(),
                        "imageTag", req.previousImageTag(),
                        "active_url", activeUrl,
                        "activeUrl", activeUrl));
    }

    private void ensureNamespace(String namespace, LogEmitter logEmitter) {
        if (client.namespaces().withName(namespace).get() == null) {
            client.namespaces()
                    .resource(new NamespaceBuilder().withNewMetadata().withName(namespace).endMetadata().build())
                    .create();
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Created namespace " + namespace);
        }
    }

    private void upsertSecret(
            String namespace,
            String secretName,
            String app,
            String deploymentId,
            Map<String, String> envConfig,
            LogEmitter logEmitter) {
        Map<String, String> encoded = new LinkedHashMap<>();
        if (envConfig != null) {
            envConfig.forEach((k, v) -> {
                if (k != null && !k.isBlank()) {
                    String safeVal = v == null ? "" : v;
                    encoded.put(k.trim(), Base64.getEncoder().encodeToString(safeVal.getBytes(StandardCharsets.UTF_8)));
                }
            });
        }

        Secret existing = client.secrets().inNamespace(namespace).withName(secretName).get();
        if (existing == null) {
            Secret created = new SecretBuilder()
                    .withNewMetadata()
                    .withName(secretName)
                    .withNamespace(namespace)
                    .addToLabels("app", app)
                    .addToLabels("cloudforge.io/deployment-id", deploymentId)
                    .endMetadata()
                    .withType("Opaque")
                    .withData(encoded)
                    .build();
            client.secrets().inNamespace(namespace).resource(created).create();
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Created Secret " + secretName);
        } else {
            client.secrets().inNamespace(namespace).withName(secretName).edit(s -> new SecretBuilder(s)
                    .editMetadata()
                    .addToLabels("cloudforge.io/deployment-id", deploymentId)
                    .endMetadata()
                    .withData(encoded)
                    .build());
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Updated Secret " + secretName);
        }
    }

    private void upsertDeployment(
            String namespace,
            String app,
            String secretName,
            String deploymentId,
            String imageTag,
            int containerPort,
            String healthCheckPath,
            LogEmitter logEmitter) {
        Deployment desired = new DeploymentBuilder()
                .withNewMetadata()
                .withName(app)
                .withNamespace(namespace)
                .addToLabels("app", app)
                .addToLabels("cloudforge.io/project", app)
                .addToLabels("cloudforge.io/deployment-id", deploymentId)
                .endMetadata()
                .withNewSpec()
                .withReplicas(1)
                .withNewSelector()
                .addToMatchLabels("app", app)
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .addToLabels("app", app)
                .addToLabels("cloudforge.io/project", app)
                .addToLabels("cloudforge.io/deployment-id", deploymentId)
                .addToAnnotations("cloudforge.io/deployment-id", deploymentId)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName(app)
                .withImage(imageTag)
                .withImagePullPolicy("IfNotPresent")
                .addNewPort()
                .withContainerPort(containerPort)
                .endPort()
                .addNewEnvFrom()
                .withNewSecretRef()
                .withName(secretName)
                .endSecretRef()
                .endEnvFrom()
                .withNewResources()
                .addToRequests("cpu", new Quantity("100m"))
                .addToRequests("memory", new Quantity("128Mi"))
                .addToLimits("cpu", new Quantity("250m"))
                .addToLimits("memory", new Quantity("256Mi"))
                .endResources()
                .withNewReadinessProbe()
                .withNewHttpGet()
                .withPath(healthCheckPath)
                .withPort(new IntOrString(containerPort))
                .endHttpGet()
                .withInitialDelaySeconds(2)
                .withPeriodSeconds(3)
                .withFailureThreshold(3)
                .endReadinessProbe()
                .withNewLivenessProbe()
                .withNewHttpGet()
                .withPath(healthCheckPath)
                .withPort(new IntOrString(containerPort))
                .endHttpGet()
                .withInitialDelaySeconds(5)
                .withPeriodSeconds(10)
                .withFailureThreshold(3)
                .endLivenessProbe()
                .endContainer()
                .endSpec()
                .endTemplate()
                .endSpec()
                .build();

        Deployment existing = client.apps().deployments().inNamespace(namespace).withName(app).get();
        if (existing == null) {
            client.apps().deployments().inNamespace(namespace).resource(desired).create();
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Created Deployment " + app + " image=" + imageTag);
        } else {
            client.apps().deployments().inNamespace(namespace).withName(app).edit(dep -> new DeploymentBuilder(desired)
                    .editMetadata()
                    .withResourceVersion(dep.getMetadata() != null ? dep.getMetadata().getResourceVersion() : null)
                    .endMetadata()
                    .build());
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Updated Deployment " + app + " image=" + imageTag);
        }
    }

    private void upsertService(String namespace, String app, int containerPort, LogEmitter logEmitter) {
        Service desired = new ServiceBuilder()
                .withNewMetadata()
                .withName(app)
                .withNamespace(namespace)
                .addToLabels("app", app)
                .endMetadata()
                .withNewSpec()
                .withType("ClusterIP")
                .addToSelector("app", app)
                .addNewPort()
                .withName("http")
                .withPort(80)
                .withTargetPort(new IntOrString(containerPort))
                .endPort()
                .endSpec()
                .build();

        Service existing = client.services().inNamespace(namespace).withName(app).get();
        if (existing == null) {
            client.services().inNamespace(namespace).resource(desired).create();
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Created Service " + app + " port 80->" + containerPort);
        } else {
            client.services().inNamespace(namespace).withName(app).edit(svc -> new ServiceBuilder(svc)
                    .editSpec()
                    .withPorts(desired.getSpec().getPorts())
                    .endSpec()
                    .build());
        }
    }

    private void upsertIngress(String namespace, String app, String host, LogEmitter logEmitter) {
        Ingress desired = new IngressBuilder()
                .withNewMetadata()
                .withName(app)
                .withNamespace(namespace)
                .addToLabels("app", app)
                .addToAnnotations("kubernetes.io/ingress.class", "traefik")
                .endMetadata()
                .withNewSpec()
                .withIngressClassName("traefik")
                .addNewRule()
                .withHost(host)
                .withNewHttp()
                .addNewPath()
                .withPath("/")
                .withPathType("Prefix")
                .withNewBackend()
                .withNewService()
                .withName(app)
                .withNewPort()
                .withNumber(80)
                .endPort()
                .endService()
                .endBackend()
                .endPath()
                .endHttp()
                .endRule()
                .endSpec()
                .build();

        Ingress existing = client.network().v1().ingresses().inNamespace(namespace).withName(app).get();
        if (existing == null) {
            client.network().v1().ingresses().inNamespace(namespace).resource(desired).create();
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT, "[DEPLOY_K8S] Created Traefik Ingress for host " + host);
        } else {
            client.network().v1().ingresses().inNamespace(namespace).withName(app).edit(ing -> new IngressBuilder(desired)
                    .editMetadata()
                    .withResourceVersion(ing.getMetadata() != null ? ing.getMetadata().getResourceVersion() : null)
                    .endMetadata()
                    .build());
        }
    }

    private List<Pod> findMatchingPods(String namespace, String app, String deploymentId) {
        List<Pod> deploymentPods = (deploymentId != null && !deploymentId.isBlank())
                ? client.pods().inNamespace(namespace)
                        .withLabel("app", app)
                        .withLabel("cloudforge.io/deployment-id", deploymentId)
                        .list()
                        .getItems()
                : List.of();
        if (!deploymentPods.isEmpty()) {
            return deploymentPods;
        }
        return client.pods().inNamespace(namespace).withLabel("app", app).list().getItems();
    }

    private void tailAndEmitPodLogs(
            String namespace,
            String podName,
            int lines,
            List<String> sensitiveValues,
            LogEmitter logEmitter) {
        try {
            String rawLog = client.pods().inNamespace(namespace).withName(podName).tailingLines(lines).getLog();
            if (rawLog == null || rawLog.isBlank()) {
                return;
            }
            for (String line : rawLog.split("\\R")) {
                if (!line.isBlank()) {
                    logEmitter.emit(LogStream.LOG_STREAM_STDERR,
                            "[POD_LOG:" + podName + "] " + LogSanitizer.sanitize(line, sensitiveValues));
                }
            }
        } catch (Exception ex) {
            logEmitter.emit(LogStream.LOG_STREAM_STDERR,
                    "[HEALTH_CHECK] Unable to fetch pod logs for " + podName + ": " + ex.getMessage());
        }
    }

    private static String detectContainerFailure(Pod pod) {
        if (pod.getStatus() == null || pod.getStatus().getContainerStatuses() == null) {
            return null;
        }
        for (ContainerStatus cs : pod.getStatus().getContainerStatuses()) {
            if (cs.getState() != null) {
                ContainerStateWaiting waiting = cs.getState().getWaiting();
                if (waiting != null && waiting.getReason() != null && FAILING_WAIT_REASONS.contains(waiting.getReason())) {
                    return waiting.getReason() + (waiting.getMessage() != null ? ": " + waiting.getMessage() : "");
                }
                ContainerStateTerminated terminated = cs.getState().getTerminated();
                if (terminated != null && ((terminated.getExitCode() != null && terminated.getExitCode() != 0)
                        || "Error".equalsIgnoreCase(terminated.getReason()))) {
                    return nonBlankOr(terminated.getReason(), "ContainerTerminated")
                            + " (exitCode=" + terminated.getExitCode() + ")";
                }
            }
        }
        return null;
    }

    private static boolean isPodReady(Pod pod) {
        if (pod.getStatus() == null) {
            return false;
        }
        if (pod.getStatus().getConditions() != null) {
            for (PodCondition cond : pod.getStatus().getConditions()) {
                if ("Ready".equalsIgnoreCase(cond.getType()) && "True".equalsIgnoreCase(cond.getStatus())) {
                    return true;
                }
            }
        }
        if (pod.getStatus().getContainerStatuses() != null && !pod.getStatus().getContainerStatuses().isEmpty()) {
            return pod.getStatus().getContainerStatuses().stream()
                    .allMatch(cs -> Boolean.TRUE.equals(cs.getReady()));
        }
        return false;
    }

    private static void awaitQuietly(long millis) {
        try {
            new CountDownLatch(1).await(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static String sanitizeK8sName(String raw) {
        String base = (raw == null || raw.isBlank()) ? "cloudforge-app" : raw.toLowerCase();
        return base.replaceAll("[^a-z0-9-]", "-").replaceAll("^-+|-+$", "");
    }

    private static String normalizePath(String path) {
        if (path == null || path.isBlank()) {
            return "/health";
        }
        return path.startsWith("/") ? path : "/" + path;
    }

    private static String stripTrailingSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    private static String nonBlankOr(String val, String fallback) {
        return (val != null && !val.isBlank()) ? val.trim() : fallback;
    }
}
