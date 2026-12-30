package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.DeploymentConfigEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface DeploymentConfigRepository extends JpaRepository<DeploymentConfigEntity, UUID> {

    Optional<DeploymentConfigEntity> findFirstByProjectIdAndDeploymentIdIsNullOrderByCreatedAtDesc(UUID projectId);

    Optional<DeploymentConfigEntity> findFirstByDeploymentIdOrderByCreatedAtDesc(UUID deploymentId);
}
