package com.cloudforge.fluxcore.hashing;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsistentHashRingTest {

    @Test
    void emptyRingReturnsEmptyResults() {
        ConsistentHashRing ring = new ConsistentHashRing();
        assertTrue(ring.getNode("deployment-1").isEmpty());
        assertTrue(ring.getReplicaNodes("deployment-1", 3).isEmpty());
        assertEquals(150, ring.getVirtualNodesPerPhysicalNode());
    }

    @Test
    void replicaLookupReturnsUniquePhysicalNodes() {
        ConsistentHashRing ring = new ConsistentHashRing(150);
        ring.addNode("worker-a");
        ring.addNode("worker-b");
        ring.addNode("worker-c");

        for (int i = 0; i < 500; i++) {
            String key = "deploy-task-" + i;
            List<String> replicas2 = ring.getReplicaNodes(key, 2);
            assertEquals(2, replicas2.size());
            assertEquals(2, new HashSet<>(replicas2).size());

            List<String> replicas5 = ring.getReplicaNodes(key, 5);
            assertEquals(3, replicas5.size());
            assertEquals(3, new HashSet<>(replicas5).size());
        }
    }

    @Test
    void distributionSkewAcrossFiveNodesAndTenThousandKeysIsBelowFifteenPercent() {
        ConsistentHashRing ring = new ConsistentHashRing(150);
        List<String> nodes = List.of("worker-1", "worker-2", "worker-3", "worker-4", "worker-5");
        nodes.forEach(ring::addNode);

        Map<String, Integer> counts = new HashMap<>();
        int totalKeys = 10_000;
        for (int i = 0; i < totalKeys; i++) {
            String owner = ring.getNode("project-" + (i % 97) + "-deployment-" + i).orElseThrow();
            counts.merge(owner, 1, Integer::sum);
        }

        double ideal = totalKeys / (double) nodes.size();
        double squaredDiffSum = 0.0;
        for (String node : nodes) {
            int count = counts.getOrDefault(node, 0);
            double diff = count - ideal;
            squaredDiffSum += diff * diff;
            double skewRatio = Math.abs(diff) / ideal;
            assertTrue(
                    skewRatio < 0.15,
                    "Expected <15% skew for " + node + " (count=" + count + ", ideal=" + ideal + ", skew=" + skewRatio + ")");
        }

        double coefficientOfVariation = Math.sqrt(squaredDiffSum / nodes.size()) / ideal;
        assertTrue(
                coefficientOfVariation < 0.15,
                "Expected coefficient of variation < 0.15, got: " + coefficientOfVariation);
    }

    @Test
    void removingOneNodeOnlyRelocatesKeysOwnedByRemovedNode() {
        ConsistentHashRing ring = new ConsistentHashRing(150);
        List<String> nodes = List.of("worker-1", "worker-2", "worker-3", "worker-4", "worker-5");
        nodes.forEach(ring::addNode);

        int totalKeys = 10_000;
        Map<String, String> before = new HashMap<>(totalKeys * 2);
        for (int i = 0; i < totalKeys; i++) {
            String key = "dag-node-key-" + i;
            before.put(key, ring.getNode(key).orElseThrow());
        }

        String removed = "worker-3";
        ring.removeNode(removed);
        assertEquals(4, ring.size());
        assertEquals(4 * 150, ring.virtualNodeCount());

        int movedFromRemoved = 0;
        int movedUnexpectedly = 0;
        Set<String> remaining = Set.of("worker-1", "worker-2", "worker-4", "worker-5");

        for (int i = 0; i < totalKeys; i++) {
            String key = "dag-node-key-" + i;
            String oldOwner = before.get(key);
            String newOwner = ring.getNode(key).orElseThrow();
            assertTrue(remaining.contains(newOwner));

            if (oldOwner.equals(removed)) {
                movedFromRemoved++;
            } else if (!oldOwner.equals(newOwner)) {
                movedUnexpectedly++;
            }
        }

        assertEquals(0, movedUnexpectedly, "Keys not on the removed node must never relocate");
        double movedFraction = movedFromRemoved / (double) totalKeys;
        assertTrue(movedFraction > 0.15 && movedFraction < 0.25, "Expected ~20% keys relocated, got: " + movedFraction);
    }

    @Test
    void invalidArgumentsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new ConsistentHashRing(0));
        ConsistentHashRing ring = new ConsistentHashRing();
        assertThrows(IllegalArgumentException.class, () -> ring.addNode(" "));
        assertThrows(IllegalArgumentException.class, () -> ring.getNode(null));
        assertThrows(IllegalArgumentException.class, () -> ring.getReplicaNodes("k", -1));
    }
}
