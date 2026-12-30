package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.IllegalStateTransitionException;
import com.cloudforge.controlplane.domain.NodeStatus;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.hibernate.query.NativeQuery;
import org.hibernate.type.StandardBasicTypes;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Repository
public class DagNodeRepositoryImpl implements DagNodeRepositoryCustom {

    @PersistenceContext
    private EntityManager entityManager;

    private final ObjectMapper objectMapper;

    public DagNodeRepositoryImpl(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    @Transactional
    public long claimAndIncrementFencingToken(UUID nodeId, String workerId) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be null or blank");
        }

        entityManager.flush();

        NativeQuery<?> query = entityManager.createNativeQuery("""
                UPDATE dag_nodes
                SET assigned_worker_id = :workerId,
                    fencing_token = fencing_token + 1,
                    attempt = attempt + 1,
                    status = 'RUNNING',
                    started_at = COALESCE(started_at, :startedAt),
                    next_retry_at = NULL,
                    version = version + 1
                WHERE id = :nodeId
                  AND status IN ('PENDING', 'READY', 'QUEUED', 'RETRYING')
                RETURNING fencing_token
                """).unwrap(NativeQuery.class);

        query.setParameter("workerId", workerId, StandardBasicTypes.STRING);
        query.setParameter("startedAt", Instant.now(), StandardBasicTypes.INSTANT);
        query.setParameter("nodeId", nodeId);

        List<?> resultList = query.getResultList();
        entityManager.clear();

        if (resultList.isEmpty()) {
            throw new IllegalStateTransitionException(
                    "DagNode",
                    "UNCLAIMABLE",
                    NodeStatus.RUNNING.name(),
                    "Unable to claim node " + nodeId + " for worker " + workerId);
        }

        return ((Number) resultList.getFirst()).longValue();
    }

    @Override
    @Transactional
    public int updateStatusWithFencingGuard(
            UUID nodeId,
            long fencingToken,
            NodeStatus newStatus,
            Instant finishedAt) {
        return updateStatusWithFencingGuard(nodeId, fencingToken, newStatus, finishedAt, null, Map.of());
    }

    @Override
    @Transactional
    public int updateStatusWithFencingGuard(
            UUID nodeId,
            long fencingToken,
            NodeStatus newStatus,
            Instant finishedAt,
            String lastError,
            Map<String, String> outputs) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(newStatus, "newStatus must not be null");

        entityManager.flush();

        String sql = switch (newStatus) {
            case SUCCEEDED, FAILED -> """
                    UPDATE dag_nodes
                    SET status = :newStatus,
                        finished_at = :finishedAt,
                        last_error = :lastError,
                        outputs = CAST(:outputsJson AS jsonb),
                        version = version + 1
                    WHERE id = :nodeId
                      AND fencing_token = :fencingToken
                      AND status = 'RUNNING'
                    """;
            case RUNNING -> """
                    UPDATE dag_nodes
                    SET status = :newStatus,
                        started_at = COALESCE(started_at, :now),
                        version = version + 1
                    WHERE id = :nodeId
                      AND fencing_token = :fencingToken
                      AND status IN ('QUEUED', 'RETRYING', 'RUNNING')
                    """;
            case RETRYING -> """
                    UPDATE dag_nodes
                    SET status = :newStatus,
                        assigned_worker_id = NULL,
                        last_error = :lastError,
                        version = version + 1
                    WHERE id = :nodeId
                      AND fencing_token = :fencingToken
                      AND status IN ('RUNNING', 'QUEUED')
                    """;
            case CANCELLED -> """
                    UPDATE dag_nodes
                    SET status = :newStatus,
                        finished_at = :finishedAt,
                        last_error = :lastError,
                        version = version + 1
                    WHERE id = :nodeId
                      AND fencing_token = :fencingToken
                      AND status NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
                    """;
            case PENDING, QUEUED -> throw new IllegalStateTransitionException(
                    "DagNode",
                    "GUARDED_MUTATION",
                    newStatus.name(),
                    "Worker fencing guard update is not valid for status " + newStatus);
        };

        NativeQuery<?> query = entityManager.createNativeQuery(sql).unwrap(NativeQuery.class);
        query.setParameter("nodeId", nodeId);
        query.setParameter("fencingToken", fencingToken, StandardBasicTypes.LONG);
        query.setParameter("newStatus", newStatus.name(), StandardBasicTypes.STRING);

        if (newStatus == NodeStatus.SUCCEEDED || newStatus == NodeStatus.FAILED || newStatus == NodeStatus.CANCELLED) {
            query.setParameter("finishedAt", finishedAt != null ? finishedAt : Instant.now(), StandardBasicTypes.INSTANT);
            query.setParameter("lastError", lastError, StandardBasicTypes.STRING);
        }
        if (newStatus == NodeStatus.SUCCEEDED || newStatus == NodeStatus.FAILED) {
            query.setParameter("outputsJson", serializeOutputs(outputs), StandardBasicTypes.STRING);
        }
        if (newStatus == NodeStatus.RUNNING) {
            query.setParameter("now", Instant.now(), StandardBasicTypes.INSTANT);
        }
        if (newStatus == NodeStatus.RETRYING) {
            query.setParameter("lastError", lastError, StandardBasicTypes.STRING);
        }

        int updated = query.executeUpdate();
        entityManager.clear();
        return updated;
    }

    @Override
    @Transactional
    public int markRetryingWithFencingGuard(
            UUID nodeId,
            long fencingToken,
            Instant nextRetryAt,
            String reason) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        entityManager.flush();

        NativeQuery<?> query = entityManager.createNativeQuery("""
                UPDATE dag_nodes
                SET status = 'RETRYING',
                    assigned_worker_id = NULL,
                    next_retry_at = :nextRetryAt,
                    last_error = :reason,
                    version = version + 1
                WHERE id = :nodeId
                  AND fencing_token = :fencingToken
                  AND status IN ('RUNNING', 'QUEUED')
                """).unwrap(NativeQuery.class);

        query.setParameter("nodeId", nodeId);
        query.setParameter("fencingToken", fencingToken, StandardBasicTypes.LONG);
        query.setParameter("nextRetryAt", nextRetryAt, StandardBasicTypes.INSTANT);
        query.setParameter("reason", reason, StandardBasicTypes.STRING);

        int updated = query.executeUpdate();
        entityManager.clear();
        return updated;
    }

    @Override
    @Transactional
    public int transitionPendingToQueued(UUID nodeId) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        entityManager.flush();

        NativeQuery<?> query = entityManager.createNativeQuery("""
                UPDATE dag_nodes
                SET status = 'QUEUED',
                    version = version + 1
                WHERE id = :nodeId
                  AND status = 'PENDING'
                """).unwrap(NativeQuery.class);
        query.setParameter("nodeId", nodeId);

        int updated = query.executeUpdate();
        entityManager.clear();
        return updated;
    }

    @Override
    @Transactional
    public int cancelRemainingNodes(UUID dagRunId, Instant finishedAt, String reason) {
        Objects.requireNonNull(dagRunId, "dagRunId must not be null");
        entityManager.flush();

        NativeQuery<?> query = entityManager.createNativeQuery("""
                UPDATE dag_nodes
                SET status = 'CANCELLED',
                    finished_at = :finishedAt,
                    last_error = COALESCE(last_error, :reason),
                    version = version + 1
                WHERE dag_run_id = :dagRunId
                  AND status IN ('PENDING', 'READY', 'QUEUED', 'RETRYING')
                """).unwrap(NativeQuery.class);
        query.setParameter("dagRunId", dagRunId);
        query.setParameter("finishedAt", finishedAt != null ? finishedAt : Instant.now(), StandardBasicTypes.INSTANT);
        query.setParameter("reason", reason, StandardBasicTypes.STRING);

        int updated = query.executeUpdate();
        entityManager.clear();
        return updated;
    }

    private String serializeOutputs(Map<String, String> outputs) {
        try {
            return objectMapper.writeValueAsString(outputs == null ? Map.of() : outputs);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Failed to serialize node outputs", ex);
        }
    }
}
