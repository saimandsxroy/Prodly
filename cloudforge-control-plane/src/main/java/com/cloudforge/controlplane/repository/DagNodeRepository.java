package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.DagNodeEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface DagNodeRepository extends JpaRepository<DagNodeEntity, UUID>, DagNodeRepositoryCustom {

    List<DagNodeEntity> findByDagRunIdOrderByNodeKeyAsc(UUID dagRunId);

    List<DagNodeEntity> findByAssignedWorkerIdAndStatus(String assignedWorkerId, String status);

    List<DagNodeEntity> findByStatusIn(List<String> statuses);
}
