package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.domain.ProjectEntity;
import com.cloudforge.controlplane.repository.ProjectRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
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

    private final ProjectRepository projectRepository;

    public ProjectController(ProjectRepository projectRepository) {
        this.projectRepository = projectRepository;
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
}
