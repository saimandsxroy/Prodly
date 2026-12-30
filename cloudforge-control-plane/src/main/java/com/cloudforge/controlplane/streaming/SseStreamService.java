package com.cloudforge.controlplane.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Bridges Redis Pub/Sub deployment channels ({@code cloudforge:events:{deploymentId}}) to
 * active HTTP Server-Sent Events ({@link SseEmitter}) streams with keepalive heartbeats and
 * automatic disconnect cleanup.
 */
@Service
public class SseStreamService implements MessageListener, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SseStreamService.class);

    private final RedisMessageListenerContainer listenerContainer;
    private final ObjectMapper objectMapper;
    private final long keepaliveIntervalMs;

    private final ConcurrentHashMap<UUID, CopyOnWriteArrayList<SseEmitter>> emittersByDeployment = new ConcurrentHashMap<>();
    private final ScheduledExecutorService keepaliveScheduler;
    private volatile boolean running;

    public SseStreamService(
            RedisMessageListenerContainer listenerContainer,
            ObjectMapper objectMapper,
            @Value("${cloudforge.sse.keepalive-interval-ms:15000}") long keepaliveIntervalMs) {
        this.listenerContainer = listenerContainer;
        this.objectMapper = objectMapper;
        this.keepaliveIntervalMs = keepaliveIntervalMs;
        this.keepaliveScheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("cf-sse-ping-", 0).factory());
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        listenerContainer.addMessageListener(
                this,
                new PatternTopic(DeploymentEventPublisher.CHANNEL_PREFIX + "*"));
        keepaliveScheduler.scheduleWithFixedDelay(
                this::sendKeepalives,
                keepaliveIntervalMs,
                keepaliveIntervalMs,
                TimeUnit.MILLISECONDS);
        running = true;
    }

    @Override
    public void stop() {
        running = false;
        listenerContainer.removeMessageListener(this);
        keepaliveScheduler.shutdownNow();
        emittersByDeployment.values().forEach(list -> list.forEach(emitter -> {
            try {
                emitter.complete();
            } catch (Exception ignored) {
                // Ignore disconnect on shutdown
            }
        }));
        emittersByDeployment.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public SseEmitter subscribe(UUID deploymentId, Object initialSnapshot) {
        SseEmitter emitter = new SseEmitter(0L);
        CopyOnWriteArrayList<SseEmitter> list = emittersByDeployment.computeIfAbsent(
                deploymentId, ignored -> new CopyOnWriteArrayList<>());
        list.add(emitter);

        Runnable cleanup = () -> removeEmitter(deploymentId, emitter);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(() -> {
            cleanup.run();
            emitter.complete();
        });
        emitter.onError(ignored -> cleanup.run());

        if (initialSnapshot != null) {
            try {
                emitter.send(SseEmitter.event()
                        .name("SNAPSHOT")
                        .data(objectMapper.writeValueAsString(initialSnapshot)));
            } catch (Exception ex) {
                cleanup.run();
                emitter.completeWithError(ex);
            }
        }
        return emitter;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String channel = new String(message.getChannel(), StandardCharsets.UTF_8);
        if (!channel.startsWith(DeploymentEventPublisher.CHANNEL_PREFIX)) {
            return;
        }
        String rawId = channel.substring(DeploymentEventPublisher.CHANNEL_PREFIX.length());
        UUID deploymentId;
        try {
            deploymentId = UUID.fromString(rawId);
        } catch (IllegalArgumentException ex) {
            return;
        }

        CopyOnWriteArrayList<SseEmitter> emitters = emittersByDeployment.get(deploymentId);
        if (emitters == null || emitters.isEmpty()) {
            return;
        }

        String payload = new String(message.getBody(), StandardCharsets.UTF_8);
        String eventName = extractEventType(payload);

        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event()
                        .name(eventName)
                        .data(payload));
            } catch (Exception ex) {
                removeEmitter(deploymentId, emitter);
            }
        }
    }

    public int activeSubscriberCount(UUID deploymentId) {
        CopyOnWriteArrayList<SseEmitter> emitters = emittersByDeployment.get(deploymentId);
        return emitters == null ? 0 : emitters.size();
    }

    private void sendKeepalives() {
        emittersByDeployment.forEach((deploymentId, emitters) -> {
            for (SseEmitter emitter : emitters) {
                try {
                    emitter.send(SseEmitter.event()
                            .name("ping")
                            .data("{\"type\":\"KEEPALIVE\"}"));
                } catch (Exception ex) {
                    removeEmitter(deploymentId, emitter);
                }
            }
        });
    }

    private void removeEmitter(UUID deploymentId, SseEmitter emitter) {
        emittersByDeployment.computeIfPresent(deploymentId, (ignored, list) -> {
            list.remove(emitter);
            return list.isEmpty() ? null : list;
        });
        log.debug("Cleaned up SSE emitter for deploymentId={}", deploymentId);
    }

    private String extractEventType(String payload) {
        try {
            JsonNode tree = objectMapper.readTree(payload);
            JsonNode typeNode = tree.get("eventType");
            if (typeNode != null && !typeNode.asText().isBlank()) {
                return typeNode.asText();
            }
        } catch (Exception ignored) {
            // Fall back to generic message event name
        }
        return "EVENT";
    }
}
