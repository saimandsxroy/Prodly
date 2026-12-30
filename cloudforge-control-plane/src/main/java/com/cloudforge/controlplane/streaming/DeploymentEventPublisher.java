package com.cloudforge.controlplane.streaming;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.UUID;

/**
 * Publishes live DAG state transitions, worker failover alerts, and log chunks to Redis Pub/Sub.
 */
@Service
public class DeploymentEventPublisher {

    public static final String CHANNEL_PREFIX = "cloudforge:events:";

    private static final Logger log = LoggerFactory.getLogger(DeploymentEventPublisher.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public DeploymentEventPublisher(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    public static String channelFor(UUID deploymentId) {
        return CHANNEL_PREFIX + deploymentId;
    }

    public void publish(DeploymentStreamEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        if (event.deploymentId() == null) {
            return;
        }
        try {
            String json = objectMapper.writeValueAsString(event);
            redisTemplate.convertAndSend(channelFor(event.deploymentId()), json);
        } catch (JsonProcessingException ex) {
            log.warn("Failed to serialize DeploymentStreamEvent type={} deploymentId={}: {}",
                    event.eventType(), event.deploymentId(), ex.getMessage());
        } catch (Exception ex) {
            log.warn("Failed to publish DeploymentStreamEvent type={} deploymentId={}: {}",
                    event.eventType(), event.deploymentId(), ex.getMessage());
        }
    }
}
