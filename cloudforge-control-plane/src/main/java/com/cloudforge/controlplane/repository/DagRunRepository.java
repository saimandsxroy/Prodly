package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.DagRunEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface DagRunRepository extends JpaRepository<DagRunEntity, UUID> {

    Optional<DagRunEntity> findFirstByDeploymentIdOrderByStartedAtDesc(UUID deploymentId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE dag_runs
            SET status = :newStatus,
                finished_at = COALESCE(:finishedAt, finished_at)
            WHERE id = :dagRunId
              AND status IN (:allowedCurrentStatuses)
            """, nativeQuery = true)
    int transitionStatusIfIn(
            @Param("dagRunId") UUID dagRunId,
            @Param("allowedCurrentStatuses") List<String> allowedCurrentStatuses,
            @Param("newStatus") String newStatus,
            @Param("finishedAt") Instant finishedAt);
}
