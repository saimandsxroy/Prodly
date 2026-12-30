package com.cloudforge.fluxcore.dag;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * Deterministic Kahn topological wave planner and thread-safe incremental DAG completion tracker.
 *
 * <p>Execution waves group independent nodes that can run concurrently. Incremental completion via
 * {@link #markCompleted(String)} updates downstream in-degrees and yields newly unblocked node IDs
 * in {@code O(out-degree)} time.</p>
 */
public final class KahnTopologicalScheduler {

    private enum NodeState {
        PENDING,
        READY,
        COMPLETED
    }

    private final DagGraph graph;
    private final String[] idByIndex;
    private final Map<String, Integer> indexById;
    private final int[][] outgoing;
    private final int[] remainingInDegree;
    private final NodeState[] states;
    private int completedCount;

    public KahnTopologicalScheduler(DagGraph graph) {
        this.graph = Objects.requireNonNull(graph, "graph must not be null");
        CycleDetector.validateAcyclic(graph);

        int n = graph.size();
        String[] sortedIds = graph.nodeIds().toArray(String[]::new);
        Arrays.sort(sortedIds);

        this.idByIndex = sortedIds;
        this.indexById = new HashMap<>(Math.max(16, n * 2));
        for (int i = 0; i < n; i++) {
            this.indexById.put(sortedIds[i], i);
        }

        this.outgoing = new int[n][];
        this.remainingInDegree = new int[n];
        this.states = new NodeState[n];

        for (int i = 0; i < n; i++) {
            String nodeId = sortedIds[i];
            List<String> dependents = graph.dependentsOf(nodeId);
            int[] outIndices = new int[dependents.size()];
            for (int j = 0; j < dependents.size(); j++) {
                outIndices[j] = indexById.get(dependents.get(j));
            }
            this.outgoing[i] = outIndices;

            int inDeg = graph.inDegree(nodeId);
            this.remainingInDegree[i] = inDeg;
            this.states[i] = (inDeg == 0) ? NodeState.READY : NodeState.PENDING;
        }
    }

    /**
     * Computes deterministic parallel execution waves for {@code graph}.
     * Wave 0 contains all nodes with in-degree 0; wave k contains nodes unblocked after wave k-1 completes.
     */
    public static List<List<String>> computeExecutionWaves(DagGraph graph) {
        Objects.requireNonNull(graph, "graph must not be null");
        CycleDetector.validateAcyclic(graph);
        if (graph.isEmpty()) {
            return List.of();
        }

        int n = graph.size();
        String[] sortedIds = graph.nodeIds().toArray(String[]::new);
        Arrays.sort(sortedIds);

        Map<String, Integer> idxMap = new HashMap<>(n * 2);
        for (int i = 0; i < n; i++) {
            idxMap.put(sortedIds[i], i);
        }

        int[] inDegrees = new int[n];
        int[][] adj = new int[n][];
        List<Integer> currentWaveIndices = new ArrayList<>();

        for (int i = 0; i < n; i++) {
            String id = sortedIds[i];
            inDegrees[i] = graph.inDegree(id);
            if (inDegrees[i] == 0) {
                currentWaveIndices.add(i);
            }
            List<String> deps = graph.dependentsOf(id);
            int[] out = new int[deps.size()];
            for (int j = 0; j < deps.size(); j++) {
                out[j] = idxMap.get(deps.get(j));
            }
            adj[i] = out;
        }

        List<List<String>> waves = new ArrayList<>();
        int visited = 0;

        while (!currentWaveIndices.isEmpty()) {
            List<String> waveIds = new ArrayList<>(currentWaveIndices.size());
            List<Integer> nextWaveIndices = new ArrayList<>();

            for (int u : currentWaveIndices) {
                waveIds.add(sortedIds[u]);
                visited++;
                for (int v : adj[u]) {
                    inDegrees[v]--;
                    if (inDegrees[v] == 0) {
                        nextWaveIndices.add(v);
                    }
                }
            }

            waves.add(List.copyOf(waveIds));
            nextWaveIndices.sort(Integer::compare);
            currentWaveIndices = nextWaveIndices;
        }

        if (visited != n) {
            throw new IllegalStateException("Unexpected cycle encountered during topological wave computation");
        }
        return List.copyOf(waves);
    }

    public List<List<String>> computeExecutionWaves() {
        return computeExecutionWaves(graph);
    }

    /**
     * Returns all nodes currently ready for execution (in-degree reduced to 0 and not yet completed).
     */
    public synchronized List<String> getReadyNodes() {
        List<String> ready = new ArrayList<>();
        for (int i = 0; i < states.length; i++) {
            if (states[i] == NodeState.READY) {
                ready.add(idByIndex[i]);
            }
        }
        return List.copyOf(ready);
    }

    /**
     * Marks {@code nodeId} as completed and decrements the remaining in-degree of each dependent
     * in {@code O(out-degree)} time.
     *
     * @return immutable list of newly unblocked dependent node IDs that reached in-degree 0
     */
    public synchronized List<String> markCompleted(String nodeId) {
        Integer idx = indexById.get(nodeId);
        if (idx == null) {
            throw new IllegalArgumentException("Unknown DAG node: " + nodeId);
        }
        if (states[idx] == NodeState.COMPLETED) {
            throw new IllegalStateException("Node already completed: " + nodeId);
        }
        if (states[idx] != NodeState.READY) {
            throw new IllegalStateException(
                    "Cannot complete node with unsatisfied dependencies ("
                            + remainingInDegree[idx] + " remaining): " + nodeId);
        }

        states[idx] = NodeState.COMPLETED;
        completedCount++;

        int[] dependents = outgoing[idx];
        if (dependents.length == 0) {
            return List.of();
        }

        List<String> newlyUnblocked = new ArrayList<>();
        for (int depIdx : dependents) {
            int updated = --remainingInDegree[depIdx];
            if (updated == 0) {
                states[depIdx] = NodeState.READY;
                newlyUnblocked.add(idByIndex[depIdx]);
            }
        }
        return List.copyOf(newlyUnblocked);
    }

    public synchronized boolean isReady(String nodeId) {
        return states[requireIndex(nodeId)] == NodeState.READY;
    }

    public synchronized boolean isCompleted(String nodeId) {
        return states[requireIndex(nodeId)] == NodeState.COMPLETED;
    }

    public synchronized int remainingInDegree(String nodeId) {
        return remainingInDegree[requireIndex(nodeId)];
    }

    public synchronized boolean isAllCompleted() {
        return completedCount == idByIndex.length;
    }

    public synchronized int completedCount() {
        return completedCount;
    }

    public int totalNodes() {
        return idByIndex.length;
    }

    public synchronized Set<String> getPendingNodes() {
        Set<String> pending = new TreeSet<>();
        for (int i = 0; i < states.length; i++) {
            if (states[i] == NodeState.PENDING) {
                pending.add(idByIndex[i]);
            }
        }
        return Set.copyOf(pending);
    }

    private int requireIndex(String nodeId) {
        Integer idx = indexById.get(nodeId);
        if (idx == null) {
            throw new IllegalArgumentException("Unknown DAG node: " + nodeId);
        }
        return idx;
    }
}
