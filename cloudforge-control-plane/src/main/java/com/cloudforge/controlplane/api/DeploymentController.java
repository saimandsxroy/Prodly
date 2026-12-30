package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.domain.DagNodeEntity;
import com.cloudforge.controlplane.domain.DagRunEntity;
import com.cloudforge.controlplane.domain.DeploymentEntity;
import com.cloudforge.controlplane.domain.DeploymentLogEntity;
import com.cloudforge.controlplane.domain.ResourceNotFoundException;
import com.cloudforge.controlplane.orchestrator.DagOrchestratorService;
import com.cloudforge.controlplane.orchestrator.DagPipelineDefinition;
import com.cloudforge.controlplane.repository.DagNodeRepository;
import com.cloudforge.controlplane.repository.DagRunRepository;
import com.cloudforge.controlplane.repository.DeploymentRepository;
import com.cloudforge.controlplane.streaming.DeploymentLogService;
import com.cloudforge.controlplane.streaming.SseStreamService;
import com.cloudforge.fluxcore.dag.DagDependencyResolver;
import com.cloudforge.fluxcore.dag.DagNode;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/deployments")
public class DeploymentController {

    public record CustomNodeRequest(
            String nodeKey,
            String stepType,
            long estimatedDurationMs,
            List<String> dependsOn
    ) {
    }

    public record TriggerDeploymentRequest(
            @NotNull UUID projectId,
            String branch,
            String commitSha,
            List<CustomNodeRequest> customDag
    ) {
    }

    public record TriggerDeploymentResponse(
            UUID deploymentId,
            UUID dagRunId,
            String status,
            long criticalPathMs,
            List<List<String>> executionWaves
    ) {
    }

    public record RollbackRequest(
            UUID targetDeploymentId
    ) {
    }

    public record RollbackResponse(
            UUID deploymentId,
            UUID dagRunId,
            UUID rollbackTargetDeploymentId,
            String status,
            String targetImageTag
    ) {
    }

    public record DagNodeView(
            UUID id,
            String nodeKey,
            String stepType,
            String status,
            List<String> dependsOn,
            String assignedWorkerId,
            long fencingToken,
            int attempt,
            int maxAttempts,
            Instant nextRetryAt,
            long estimatedDurationMs,
            String lastError,
            Map<String, String> outputs,
            Instant startedAt,
            Instant finishedAt
    ) {
        static DagNodeView from(DagNodeEntity entity) {
            return new DagNodeView(
                    entity.getId(),
                    entity.getNodeKey(),
                    entity.getStepType(),
                    entity.getStatus(),
                    entity.getDependsOn(),
                    entity.getAssignedWorkerId(),
                    entity.getFencingToken(),
                    entity.getAttempt(),
                    entity.getMaxAttempts(),
                    entity.getNextRetryAt(),
                    entity.getEstimatedDurationMs(),
                    entity.getLastError(),
                    entity.getOutputs(),
                    entity.getStartedAt(),
                    entity.getFinishedAt());
        }
    }

    public record DeploymentDetailResponse(
            UUID id,
            UUID projectId,
            String commitSha,
            String branch,
            String status,
            String activeUrl,
            String imageTag,
            String previousImageTag,
            UUID rollbackTargetDeploymentId,
            UUID dagRunId,
            String dagRunStatus,
            long criticalPathMs,
            Instant createdAt,
            Instant finishedAt,
            List<DagNodeView> nodes
    ) {
    }

    public record DeploymentLogView(
            Long id,
            UUID deploymentId,
            UUID nodeId,
            String stepType,
            String level,
            String message,
            Instant createdAt
    ) {
        static DeploymentLogView from(DeploymentLogEntity entity) {
            return new DeploymentLogView(
                    entity.getId(),
                    entity.getDeploymentId(),
                    entity.getNodeId(),
                    entity.getStepType(),
                    entity.getLevel(),
                    entity.getMessage(),
                    entity.getCreatedAt());
        }
    }

    private final DagOrchestratorService orchestratorService;
    private final DeploymentRepository deploymentRepository;
    private final DagRunRepository dagRunRepository;
    private final DagNodeRepository dagNodeRepository;
    private final DeploymentLogService deploymentLogService;
    private final SseStreamService sseStreamService;

    public DeploymentController(
            DagOrchestratorService orchestratorService,
            DeploymentRepository deploymentRepository,
            DagRunRepository dagRunRepository,
            DagNodeRepository dagNodeRepository,
            DeploymentLogService deploymentLogService,
            SseStreamService sseStreamService) {
        this.orchestratorService = orchestratorService;
        this.deploymentRepository = deploymentRepository;
        this.dagRunRepository = dagRunRepository;
        this.dagNodeRepository = dagNodeRepository;
        this.deploymentLogService = deploymentLogService;
        this.sseStreamService = sseStreamService;
    }

    @PostMapping
    public ResponseEntity<TriggerDeploymentResponse> triggerDeployment(
            @Valid @RequestBody TriggerDeploymentRequest request) {
        List<DagPipelineDefinition.NodeSpec> customSpecs = null;
        if (request.customDag() != null && !request.customDag().isEmpty()) {
            customSpecs = request.customDag().stream()
                    .map(n -> new DagPipelineDefinition.NodeSpec(
                            n.nodeKey(),
                            (n.stepType() == null || n.stepType().isBlank()) ? "BUILD" : n.stepType(),
                            n.estimatedDurationMs() > 0 ? n.estimatedDurationMs() : 1000L,
                            n.dependsOn()))
                    .toList();
        }

        DagOrchestratorService.TriggerDeploymentResult result = orchestratorService.triggerDeployment(
                request.projectId(),
                request.branch(),
                request.commitSha(),
                customSpecs);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new TriggerDeploymentResponse(
                result.deploymentId(),
                result.dagRunId(),
                result.status(),
                result.criticalPathMs(),
                result.executionWaves()));
    }

    @PostMapping("/{id}/rollback")
    public ResponseEntity<RollbackResponse> rollbackDeployment(
            @PathVariable("id") UUID deploymentId,
            @RequestBody(required = false) RollbackRequest request) {
        UUID targetId = request != null ? request.targetDeploymentId() : null;
        DagOrchestratorService.ManualRollbackResult result = orchestratorService.triggerManualRollback(
                deploymentId, targetId);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new RollbackResponse(
                result.deploymentId(),
                result.dagRunId(),
                result.rollbackTargetDeploymentId(),
                result.status(),
                result.targetImageTag()));
    }

    @GetMapping("/{id}")
    public DeploymentDetailResponse getDeployment(@PathVariable("id") UUID deploymentId) {
        return buildDeploymentView(deploymentId);
    }

    @GetMapping("/{id}/logs")
    public List<DeploymentLogView> getDeploymentLogs(
            @PathVariable("id") UUID deploymentId,
            @RequestParam(name = "afterId", defaultValue = "0") long afterId,
            @RequestParam(name = "limit", defaultValue = "500") int limit) {
        deploymentRepository.findById(deploymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Deployment not found: " + deploymentId));
        return deploymentLogService.getLogs(deploymentId, afterId, limit).stream()
                .map(DeploymentLogView::from)
                .toList();
    }

    @GetMapping(value = "/{id}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamDeployment(@PathVariable("id") UUID deploymentId) {
        DeploymentDetailResponse snapshot = buildDeploymentView(deploymentId);
        return sseStreamService.subscribe(deploymentId, snapshot);
    }

    private DeploymentDetailResponse buildDeploymentView(UUID deploymentId) {
        DeploymentEntity deployment = deploymentRepository.findById(deploymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Deployment not found: " + deploymentId));

        DagRunEntity dagRun = dagRunRepository.findFirstByDeploymentIdOrderByStartedAtDesc(deploymentId)
                .orElse(null);

        List<DagNodeView> orderedNodes = List.of();
        if (dagRun != null) {
            List<DagNodeEntity> rawNodes = dagNodeRepository.findByDagRunIdOrderByNodeKeyAsc(dagRun.getId());
            orderedNodes = orderTopologically(rawNodes);
        }

        return new DeploymentDetailResponse(
                deployment.getId(),
                deployment.getProjectId(),
                deployment.getCommitSha(),
                deployment.getBranch(),
                deployment.getStatus(),
                deployment.getActiveUrl(),
                deployment.getImageTag(),
                deployment.getPreviousImageTag(),
                deployment.getRollbackTargetDeploymentId(),
                dagRun != null ? dagRun.getId() : null,
                dagRun != null ? dagRun.getStatus() : null,
                dagRun != null ? dagRun.getCriticalPathMs() : 0L,
                deployment.getCreatedAt(),
                deployment.getFinishedAt(),
                orderedNodes);
    }

    private static List<DagNodeView> orderTopologically(List<DagNodeEntity> entities) {
        if (entities.isEmpty()) {
            return List.of();
        }
        try {
            Map<String, DagNodeEntity> byKey = new LinkedHashMap<>();
            List<DagNode> fluxNodes = new ArrayList<>(entities.size());
            for (DagNodeEntity e : entities) {
                byKey.put(e.getNodeKey(), e);
                fluxNodes.add(new DagNode(
                        e.getNodeKey(),
                        e.getStepType(),
                        e.getEstimatedDurationMs(),
                        Set.copyOf(e.getDependsOn())));
            }
            List<String> topoKeys = DagDependencyResolver.topologicalOrder(fluxNodes);
            List<DagNodeView> ordered = new ArrayList<>(entities.size());
            for (String key : topoKeys) {
                DagNodeEntity entity = byKey.get(key);
                if (entity != null) {
                    ordered.add(DagNodeView.from(entity));
                }
            }
            return ordered;
        } catch (Exception ex) {
            return entities.stream().map(DagNodeView::from).toList();
        }
    }
}
