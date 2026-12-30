package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.ProjectEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ProjectRepository extends JpaRepository<ProjectEntity, UUID> {

    Optional<ProjectEntity> findByName(String name);

    List<ProjectEntity> findAllByOrderByCreatedAtAsc();
}
