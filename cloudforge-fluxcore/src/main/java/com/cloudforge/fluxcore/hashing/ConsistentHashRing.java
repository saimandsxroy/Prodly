package com.cloudforge.fluxcore.hashing;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe consistent hash ring backed by a {@link TreeMap} and SHA-256 64-bit hashes
 * with configurable virtual nodes per physical worker node.
 */
public final class ConsistentHashRing {

    public static final int DEFAULT_VIRTUAL_NODES = 150;

    private static final ThreadLocal<MessageDigest> SHA256_DIGEST = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable in JVM", ex);
        }
    });

    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new HashSet<>();
    private final Map<String, long[]> nodeVirtualHashes = new HashMap<>();
    private final int virtualNodesPerPhysicalNode;

    public ConsistentHashRing() {
        this(DEFAULT_VIRTUAL_NODES);
    }

    public ConsistentHashRing(int virtualNodesPerPhysicalNode) {
        if (virtualNodesPerPhysicalNode < 1) {
            throw new IllegalArgumentException(
                    "virtualNodesPerPhysicalNode must be >= 1, got: " + virtualNodesPerPhysicalNode);
        }
        this.virtualNodesPerPhysicalNode = virtualNodesPerPhysicalNode;
    }

    /**
     * Registers a physical node and places its virtual nodes around the ring.
     * Adding an already registered node is an idempotent no-op.
     */
    public void addNode(String nodeId) {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be null or blank");
        }
        lock.writeLock().lock();
        try {
            if (!physicalNodes.add(nodeId)) {
                return;
            }
            long[] hashes = new long[virtualNodesPerPhysicalNode];
            for (int i = 0; i < virtualNodesPerPhysicalNode; i++) {
                long h = hash(nodeId + "#" + i);
                int salt = 0;
                while (ring.containsKey(h)) {
                    salt++;
                    h = hash(nodeId + "#" + i + ":" + salt);
                }
                hashes[i] = h;
                ring.put(h, nodeId);
            }
            nodeVirtualHashes.put(nodeId, hashes);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Removes a physical node and all of its virtual nodes from the ring.
     */
    public void removeNode(String nodeId) {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be null or blank");
        }
        lock.writeLock().lock();
        try {
            if (!physicalNodes.remove(nodeId)) {
                return;
            }
            long[] hashes = nodeVirtualHashes.remove(nodeId);
            if (hashes != null) {
                for (long h : hashes) {
                    ring.remove(h);
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Resolves the primary physical node responsible for {@code key}.
     */
    public Optional<String> getNode(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        lock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                return Optional.empty();
            }
            long keyHash = hash(key);
            Map.Entry<Long, String> entry = ring.ceilingEntry(keyHash);
            if (entry == null) {
                entry = ring.firstEntry();
            }
            return Optional.of(entry.getValue());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Returns up to {@code count} distinct physical nodes encountered clockwise starting at {@code key}'s hash.
     */
    public List<String> getReplicaNodes(String key, int count) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (count < 0) {
            throw new IllegalArgumentException("count must be >= 0, got: " + count);
        }
        lock.readLock().lock();
        try {
            if (count == 0 || ring.isEmpty()) {
                return List.of();
            }
            int targetCount = Math.min(count, physicalNodes.size());
            Set<String> replicas = new LinkedHashSet<>(targetCount * 2);
            long keyHash = hash(key);

            NavigableMap<Long, String> tail = ring.tailMap(keyHash, true);
            for (String nodeId : tail.values()) {
                replicas.add(nodeId);
                if (replicas.size() == targetCount) {
                    return List.copyOf(replicas);
                }
            }

            for (String nodeId : ring.values()) {
                replicas.add(nodeId);
                if (replicas.size() == targetCount) {
                    break;
                }
            }
            return List.copyOf(replicas);
        } finally {
            lock.readLock().unlock();
        }
    }

    public int size() {
        lock.readLock().lock();
        try {
            return physicalNodes.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    public int virtualNodeCount() {
        lock.readLock().lock();
        try {
            return ring.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    public int getVirtualNodesPerPhysicalNode() {
        return virtualNodesPerPhysicalNode;
    }

    public Set<String> getNodes() {
        lock.readLock().lock();
        try {
            return Set.copyOf(physicalNodes);
        } finally {
            lock.readLock().unlock();
        }
    }

    static long hash(String input) {
        MessageDigest digest = SHA256_DIGEST.get();
        digest.reset();
        byte[] bytes = digest.digest(input.getBytes(StandardCharsets.UTF_8));
        return ((long) (bytes[0] & 0xFF) << 56)
                | ((long) (bytes[1] & 0xFF) << 48)
                | ((long) (bytes[2] & 0xFF) << 40)
                | ((long) (bytes[3] & 0xFF) << 32)
                | ((long) (bytes[4] & 0xFF) << 24)
                | ((long) (bytes[5] & 0xFF) << 16)
                | ((long) (bytes[6] & 0xFF) << 8)
                | ((long) (bytes[7] & 0xFF));
    }
}
