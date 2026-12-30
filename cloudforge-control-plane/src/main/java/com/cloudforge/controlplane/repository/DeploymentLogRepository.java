package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.DeploymentLogEntity;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface DeploymentLogRepository extends JpaRepository<DeploymentLogEntity, Long> {

    List<DeploymentLogEntity> findByDeploymentIdAndIdGreaterThanOrderByIdAsc(
            UUID deploymentId,
            long afterId,
            Pageable pageable);

    List<DeploymentLogEntity> findByDeploymentIdOrderByIdAsc(UUID deploymentId);
}
