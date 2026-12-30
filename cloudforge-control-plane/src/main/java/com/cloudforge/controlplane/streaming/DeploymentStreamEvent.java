package com.cloudforge.controlplane.streaming;

import java.time.Instant;
import java.util.UUID;

/**
 * Real-time event envelope published over Redis Pub/Sub ({@code cloudforge:events:{deploymentId}})
 * and streamed directly to SSE clients.
 */
public record DeploymentStreamEvent(
        String eventType,
        UUID deploymentId,
        UUID dagRunId,
        UUID nodeId,
        String nodeKey,
        String status,
        String workerId,
        Long fencingToken,
        Integer attempt,
        String stream,
        String message,
        String traceId,
        Instant timestamp
) {
    public static DeploymentStreamEvent of(
            String eventType,
            UUID deploymentId,
            UUID dagRunId,
            UUID nodeId,
            String nodeKey,
            String status,
            String workerId,
            Long fencingToken,
            Integer attempt,
            String message,
            String traceId) {
        return new DeploymentStreamEvent(
                eventType,
                deploymentId,
                dagRunId,
                nodeId,
                nodeKey,
                status,
                workerId,
                fencingToken,
                attempt,
                null,
                message,
                traceId,
                Instant.now());
    }

    public static DeploymentStreamEvent logChunk(
            UUID deploymentId,
            UUID dagRunId,
            UUID nodeId,
            String nodeKey,
            String workerId,
            long fencingToken,
            String stream,
            String line,
            String traceId,
            Instant timestamp) {
        return new DeploymentStreamEvent(
                "LOG_CHUNK",
                deploymentId,
                dagRunId,
                nodeId,
                nodeKey,
                null,
                workerId,
                fencingToken,
                null,
                stream,
                line,
                traceId,
                timestamp != null ? timestamp : Instant.now());
    }
}
