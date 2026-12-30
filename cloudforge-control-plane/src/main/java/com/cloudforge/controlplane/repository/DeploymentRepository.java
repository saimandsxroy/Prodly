package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.DeploymentEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface DeploymentRepository extends JpaRepository<DeploymentEntity, UUID> {

    List<DeploymentEntity> findByProjectIdOrderByCreatedAtDesc(UUID projectId);

    Page<DeploymentEntity> findByProjectIdOrderByCreatedAtDesc(UUID projectId, Pageable pageable);

    Optional<DeploymentEntity> findFirstByProjectIdAndStatusInOrderByCreatedAtDesc(
            UUID projectId,
            List<String> statuses);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE deployments
            SET status = :newStatus,
                active_url = COALESCE(:activeUrl, active_url),
                image_tag = COALESCE(:imageTag, image_tag),
                finished_at = COALESCE(:finishedAt, finished_at)
            WHERE id = :deploymentId
              AND status IN (:allowedCurrentStatuses)
            """, nativeQuery = true)
    int transitionStatusIfIn(
            @Param("deploymentId") UUID deploymentId,
            @Param("allowedCurrentStatuses") List<String> allowedCurrentStatuses,
            @Param("newStatus") String newStatus,
            @Param("activeUrl") String activeUrl,
            @Param("imageTag") String imageTag,
            @Param("finishedAt") Instant finishedAt);

    default int transitionStatusIfIn(
            UUID deploymentId,
            List<String> allowedCurrentStatuses,
            String newStatus,
            String activeUrl,
            Instant finishedAt) {
        return transitionStatusIfIn(deploymentId, allowedCurrentStatuses, newStatus, activeUrl, null, finishedAt);
    }

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE deployments
            SET active_url = COALESCE(:activeUrl, active_url),
                image_tag = COALESCE(:imageTag, image_tag)
            WHERE id = :deploymentId
            """, nativeQuery = true)
    int updateReleaseMetadata(
            @Param("deploymentId") UUID deploymentId,
            @Param("activeUrl") String activeUrl,
            @Param("imageTag") String imageTag);
}
