package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.DeploymentEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface DeploymentRepository extends JpaRepository<DeploymentEntity, UUID> {

    List<DeploymentEntity> findByProjectIdOrderByCreatedAtDesc(UUID projectId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE deployments
            SET status = :newStatus,
                active_url = COALESCE(:activeUrl, active_url),
                finished_at = COALESCE(:finishedAt, finished_at)
            WHERE id = :deploymentId
              AND status IN (:allowedCurrentStatuses)
            """, nativeQuery = true)
    int transitionStatusIfIn(
            @Param("deploymentId") UUID deploymentId,
            @Param("allowedCurrentStatuses") List<String> allowedCurrentStatuses,
            @Param("newStatus") String newStatus,
            @Param("activeUrl") String activeUrl,
            @Param("finishedAt") Instant finishedAt);
}
