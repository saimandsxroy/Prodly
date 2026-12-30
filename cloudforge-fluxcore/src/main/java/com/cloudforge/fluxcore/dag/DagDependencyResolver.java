package com.cloudforge.fluxcore.dag;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Pure dependency-resolution helper combining {@link DagGraph} validation with
 * {@link KahnTopologicalScheduler} wave computation and completion replay.
 */
public final class DagDependencyResolver {

    public record ResolutionResult(
            List<List<String>> executionWaves,
            List<String> topologicalOrder,
            List<String> readyNodeIds,
            boolean allCompleted
    ) {
        public ResolutionResult {
            executionWaves = List.copyOf(executionWaves);
            topologicalOrder = List.copyOf(topologicalOrder);
            readyNodeIds = List.copyOf(readyNodeIds);
        }
    }

    private DagDependencyResolver() {
    }

    /**
     * Computes topological waves and replays {@code completedNodeIds} in wave order to determine
     * the exact set of newly unblocked ready nodes and overall completion status.
     */
    public static ResolutionResult resolve(Collection<DagNode> nodes, Set<String> completedNodeIds) {
        Objects.requireNonNull(nodes, "nodes must not be null");
        Set<String> completed = completedNodeIds == null ? Set.of() : completedNodeIds;
        if (nodes.isEmpty()) {
            return new ResolutionResult(List.of(), List.of(), List.of(), true);
        }

        DagGraph graph = DagGraph.fromNodes(nodes);
        KahnTopologicalScheduler scheduler = new KahnTopologicalScheduler(graph);
        List<List<String>> waves = scheduler.computeExecutionWaves();

        List<String> topoOrder = new ArrayList<>(graph.size());
        for (List<String> wave : waves) {
            for (String nodeId : wave) {
                topoOrder.add(nodeId);
                if (completed.contains(nodeId) && scheduler.isReady(nodeId)) {
                    scheduler.markCompleted(nodeId);
                }
            }
        }

        return new ResolutionResult(
                waves,
                topoOrder,
                scheduler.getReadyNodes(),
                scheduler.isAllCompleted());
    }

    /**
     * Returns a deterministic topological ordering of {@code nodes}.
     */
    public static List<String> topologicalOrder(Collection<DagNode> nodes) {
        return resolve(nodes, Set.of()).topologicalOrder();
    }
}
