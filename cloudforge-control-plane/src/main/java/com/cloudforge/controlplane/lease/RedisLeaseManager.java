package com.cloudforge.controlplane.lease;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Atomic Redis lease manager backed exclusively by Lua scripts ({@code acquire_lease.lua},
 * {@code renew_lease.lua}, {@code release_lease.lua}) to guarantee split-brain-free check-and-set.
 */
@Service
public class RedisLeaseManager {

    private static final Logger log = LoggerFactory.getLogger(RedisLeaseManager.class);
    private static final String LEASE_KEY_PREFIX = "lease:node:";

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<Long> acquireScript;
    private final DefaultRedisScript<Long> renewScript;
    private final DefaultRedisScript<Long> releaseScript;

    public RedisLeaseManager(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.acquireScript = loadScript("lua/acquire_lease.lua");
        this.renewScript = loadScript("lua/renew_lease.lua");
        this.releaseScript = loadScript("lua/release_lease.lua");
    }

    public boolean acquireLease(UUID nodeId, String workerId, long fencingToken, long ttlMs) {
        validateLeaseArgs(nodeId, workerId, fencingToken);
        if (ttlMs <= 0) {
            throw new IllegalArgumentException("ttlMs must be > 0, got: " + ttlMs);
        }
        Long result = redisTemplate.execute(
                acquireScript,
                List.of(leaseKey(nodeId)),
                leaseValue(workerId, fencingToken),
                String.valueOf(ttlMs));
        boolean acquired = Long.valueOf(1L).equals(result);
        log.debug("Lease acquire nodeId={} workerId={} fencingToken={} ttlMs={} -> {}",
                nodeId, workerId, fencingToken, ttlMs, acquired);
        return acquired;
    }

    public boolean renewLease(UUID nodeId, String workerId, long fencingToken, long ttlMs) {
        validateLeaseArgs(nodeId, workerId, fencingToken);
        if (ttlMs <= 0) {
            throw new IllegalArgumentException("ttlMs must be > 0, got: " + ttlMs);
        }
        Long result = redisTemplate.execute(
                renewScript,
                List.of(leaseKey(nodeId)),
                leaseValue(workerId, fencingToken),
                String.valueOf(ttlMs));
        return Long.valueOf(1L).equals(result);
    }

    public boolean releaseLease(UUID nodeId, String workerId, long fencingToken) {
        validateLeaseArgs(nodeId, workerId, fencingToken);
        Long result = redisTemplate.execute(
                releaseScript,
                List.of(leaseKey(nodeId)),
                leaseValue(workerId, fencingToken));
        boolean released = Long.valueOf(1L).equals(result);
        log.debug("Lease release nodeId={} workerId={} fencingToken={} -> {}",
                nodeId, workerId, fencingToken, released);
        return released;
    }

    public boolean isLeaseHeldBy(UUID nodeId, String workerId, long fencingToken) {
        validateLeaseArgs(nodeId, workerId, fencingToken);
        String current = redisTemplate.opsForValue().get(leaseKey(nodeId));
        return leaseValue(workerId, fencingToken).equals(current);
    }

    public Optional<String> getLeaseOwner(UUID nodeId) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        return Optional.ofNullable(redisTemplate.opsForValue().get(leaseKey(nodeId)));
    }

    public Set<String> findAllActiveLeaseKeys() {
        Set<String> keys = redisTemplate.keys(LEASE_KEY_PREFIX + "*");
        return keys == null ? Set.of() : Set.copyOf(keys);
    }

    public static String leaseKey(UUID nodeId) {
        return LEASE_KEY_PREFIX + nodeId;
    }

    public static String leaseValue(String workerId, long fencingToken) {
        return workerId + ":" + fencingToken;
    }

    private static void validateLeaseArgs(UUID nodeId, String workerId, long fencingToken) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be null or blank");
        }
        if (fencingToken <= 0) {
            throw new IllegalArgumentException("fencingToken must be positive, got: " + fencingToken);
        }
    }

    private static DefaultRedisScript<Long> loadScript(String classpathLocation) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource(classpathLocation)));
        script.setResultType(Long.class);
        return script;
    }
}
