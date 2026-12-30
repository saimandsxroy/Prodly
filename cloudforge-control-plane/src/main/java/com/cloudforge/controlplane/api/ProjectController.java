package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.domain.DeploymentConfigEntity;
import com.cloudforge.controlplane.domain.DeploymentEntity;
import com.cloudforge.controlplane.domain.ProjectEntity;
import com.cloudforge.controlplane.domain.ResourceNotFoundException;
import com.cloudforge.controlplane.repository.DeploymentConfigRepository;
import com.cloudforge.controlplane.repository.DeploymentRepository;
import com.cloudforge.controlplane.repository.ProjectRepository;
import com.cloudforge.controlplane.security.ConfigEncryptionService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/projects")
public class ProjectController {

    public record CreateProjectRequest(
            @NotBlank String name,
            @NotBlank String repoUrl,
            String defaultBranch,
            Boolean isSandboxTemplate
    ) {
    }

    public record ProjectResponse(
            UUID id,
            String name,
            String repoUrl,
            String defaultBranch,
            boolean isSandboxTemplate,
            Instant createdAt,
            Instant updatedAt
    ) {
        static ProjectResponse from(ProjectEntity entity) {
            return new ProjectResponse(
                    entity.getId(),
                    entity.getName(),
                    entity.getRepoUrl(),
                    entity.getDefaultBranch(),
                    entity.isSandboxTemplate(),
                    entity.getCreatedAt(),
                    entity.getUpdatedAt());
        }
    }

    public record UpdateProjectConfigRequest(
            Map<String, String> envVars,
            String rawEnv,
            @Min(1) @Max(65535) Integer port,
            String healthCheckPath
    ) {
    }

    public record ProjectConfigResponse(
            UUID configId,
            UUID projectId,
            int port,
            String healthCheckPath,
            List<String> configuredKeys,
            boolean encryptedAtRest,
            Instant createdAt
    ) {
    }

    public record DeploymentSummaryView(
            UUID id,
            UUID projectId,
            String commitSha,
            String branch,
            String status,
            String activeUrl,
            String imageTag,
            UUID rollbackTargetDeploymentId,
            Instant createdAt,
            Instant finishedAt
    ) {
        static DeploymentSummaryView from(DeploymentEntity entity) {
            return new DeploymentSummaryView(
                    entity.getId(),
                    entity.getProjectId(),
                    entity.getCommitSha(),
                    entity.getBranch(),
                    entity.getStatus(),
                    entity.getActiveUrl(),
                    entity.getImageTag(),
                    entity.getRollbackTargetDeploymentId(),
                    entity.getCreatedAt(),
                    entity.getFinishedAt());
        }
    }

    public record DeploymentHistoryPage(
            UUID projectId,
            int page,
            int size,
            long totalElements,
            int totalPages,
            List<DeploymentSummaryView> deployments
    ) {
    }

    private final ProjectRepository projectRepository;
    private final DeploymentConfigRepository configRepository;
    private final DeploymentRepository deploymentRepository;
    private final ConfigEncryptionService encryptionService;

    public ProjectController(
            ProjectRepository projectRepository,
            DeploymentConfigRepository configRepository,
            DeploymentRepository deploymentRepository,
            ConfigEncryptionService encryptionService) {
        this.projectRepository = projectRepository;
        this.configRepository = configRepository;
        this.deploymentRepository = deploymentRepository;
        this.encryptionService = encryptionService;
    }

    @PostMapping
    public ResponseEntity<ProjectResponse> createProject(@Valid @RequestBody CreateProjectRequest request) {
        Instant now = Instant.now();
        ProjectEntity entity = new ProjectEntity(
                UUID.randomUUID(),
                request.name().trim(),
                request.repoUrl().trim(),
                request.defaultBranch(),
                Boolean.TRUE.equals(request.isSandboxTemplate()),
                now);
        ProjectEntity saved = projectRepository.save(entity);
        return ResponseEntity.status(HttpStatus.CREATED).body(ProjectResponse.from(saved));
    }

    @GetMapping
    public List<ProjectResponse> listProjects() {
        return projectRepository.findAllByOrderByCreatedAtAsc().stream()
                .map(ProjectResponse::from)
                .toList();
    }

    @GetMapping("/{id}/deployments")
    public DeploymentHistoryPage getDeploymentHistory(
            @PathVariable("id") UUID projectId,
            @RequestParam(name = "page", defaultValue = "0") int page,
            @RequestParam(name = "size", defaultValue = "20") int size) {
        projectRepository.findById(projectId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found: " + projectId));
        int safePage = Math.max(0, page);
        int safeSize = Math.max(1, Math.min(size, 100));
        Page<DeploymentEntity> result = deploymentRepository.findByProjectIdOrderByCreatedAtDesc(
                projectId, PageRequest.of(safePage, safeSize));
        return new DeploymentHistoryPage(
                projectId,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.getContent().stream().map(DeploymentSummaryView::from).toList());
    }

    @PutMapping("/{id}/config")
    public ResponseEntity<ProjectConfigResponse> updateProjectConfig(
            @PathVariable("id") UUID projectId,
            @Valid @RequestBody UpdateProjectConfigRequest request) {
        projectRepository.findById(projectId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found: " + projectId));

        if (request.healthCheckPath() != null && !request.healthCheckPath().isBlank()
                && !request.healthCheckPath().trim().startsWith("/")) {
            throw new IllegalArgumentException("healthCheckPath must start with '/'");
        }

        DeploymentConfigEntity config = configRepository
                .findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(projectId)
                .orElseGet(() -> new DeploymentConfigEntity(
                        UUID.randomUUID(),
                        projectId,
                        null,
                        "",
                        8080,
                        "/health",
                        Instant.now()));

        Map<String, String> mergedEnv = new LinkedHashMap<>();
        if (request.envVars() != null) {
            request.envVars().forEach((k, v) -> {
                if (k != null && !k.isBlank()) {
                    mergedEnv.put(k.trim(), v == null ? "" : v);
                }
            });
        } else if (request.rawEnv() != null) {
            mergedEnv.putAll(ConfigEncryptionService.parseEnvMap(request.rawEnv()));
        } else {
            mergedEnv.putAll(encryptionService.decryptToEnvMap(config.getEnvVarsEncrypted()));
        }

        String encryptedPayload = encryptionService.encryptEnvMap(mergedEnv);
        config.updateSettings(encryptedPayload, request.port(), request.healthCheckPath());
        DeploymentConfigEntity saved = configRepository.save(config);

        return ResponseEntity.ok(new ProjectConfigResponse(
                saved.getId(),
                saved.getProjectId(),
                saved.getPort(),
                saved.getHealthCheckPath(),
                List.copyOf(mergedEnv.keySet()),
                encryptionService.isEncrypted(saved.getEnvVarsEncrypted()),
                saved.getCreatedAt()));
    }
}
