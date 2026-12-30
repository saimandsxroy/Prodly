package com.cloudforge.controlplane.streaming;

import com.cloudforge.controlplane.domain.DeploymentLogEntity;
import com.cloudforge.controlplane.repository.DeploymentLogRepository;
import com.cloudforge.fluxcore.security.LogSanitizer;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Persists sanitized build and runtime log chunks into {@code deployment_logs}
 * asynchronously on Java 21 Virtual Threads without blocking gRPC ingestion.
 */
@Service
public class DeploymentLogService {

    private static final Logger log = LoggerFactory.getLogger(DeploymentLogService.class);
    private static final int MAX_MESSAGE_LENGTH = 8_192;

    private final DeploymentLogRepository logRepository;
    private final ExecutorService logPersistenceExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public DeploymentLogService(DeploymentLogRepository logRepository) {
        this.logRepository = logRepository;
    }

    @PreDestroy
    public void shutdown() {
        logPersistenceExecutor.shutdown();
    }

    public void appendAsync(
            UUID deploymentId,
            UUID nodeId,
            String stepType,
            String level,
            String rawMessage,
            Instant createdAt) {
        if (deploymentId == null || rawMessage == null) {
            return;
        }
        String sanitized = LogSanitizer.sanitize(rawMessage);
        if (sanitized.length() > MAX_MESSAGE_LENGTH) {
            sanitized = sanitized.substring(0, MAX_MESSAGE_LENGTH) + "...[truncated]";
        }
        String safeStep = (stepType == null || stepType.isBlank()) ? "UNKNOWN" : stepType;
        String safeLevel = (level == null || level.isBlank()) ? "INFO" : level;
        Instant timestamp = createdAt != null ? createdAt : Instant.now();
        String finalMessage = sanitized;

        logPersistenceExecutor.submit(() -> {
            try {
                logRepository.save(new DeploymentLogEntity(
                        deploymentId,
                        nodeId,
                        safeStep,
                        safeLevel,
                        finalMessage,
                        timestamp));
            } catch (Exception ex) {
                log.warn("Failed persisting deployment log deploymentId={} nodeId={}: {}",
                        deploymentId, nodeId, ex.getMessage());
            }
        });
    }

    public List<DeploymentLogEntity> getLogs(UUID deploymentId, long afterId, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 1_000));
        return logRepository.findByDeploymentIdAndIdGreaterThanOrderByIdAsc(
                deploymentId,
                Math.max(0L, afterId),
                PageRequest.of(0, safeLimit));
    }
}
