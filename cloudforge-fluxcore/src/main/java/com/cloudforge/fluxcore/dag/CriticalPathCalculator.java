package com.cloudforge.fluxcore.dag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Computes the Critical Path Method (CPM) longest path over topological order using
 * each node's {@link DagNode#estimatedDurationMs()}.
 */
public final class CriticalPathCalculator {

    public record CriticalPathResult(
            List<String> criticalPath,
            long totalDurationMs,
            Map<String, Long> earliestStartMs,
            Map<String, Long> earliestFinishMs,
            Map<String, Long> slackMs
    ) {
        public CriticalPathResult {
            criticalPath = List.copyOf(criticalPath);
            earliestStartMs = Collections.unmodifiableMap(new LinkedHashMap<>(earliestStartMs));
            earliestFinishMs = Collections.unmodifiableMap(new LinkedHashMap<>(earliestFinishMs));
            slackMs = Collections.unmodifiableMap(new LinkedHashMap<>(slackMs));
        }
    }

    private CriticalPathCalculator() {
    }

    /**
     * Calculates the critical path, total minimum execution duration, earliest timings, and slack.
     */
    public static CriticalPathResult calculate(DagGraph graph) {
        Objects.requireNonNull(graph, "graph must not be null");
        List<List<String>> waves = KahnTopologicalScheduler.computeExecutionWaves(graph);
        if (waves.isEmpty()) {
            return new CriticalPathResult(List.of(), 0L, Map.of(), Map.of(), Map.of());
        }

        List<String> topoOrder = new ArrayList<>(graph.size());
        for (List<String> wave : waves) {
            topoOrder.addAll(wave);
        }

        Map<String, Long> earliestStart = new LinkedHashMap<>(graph.size() * 2);
        Map<String, Long> earliestFinish = new LinkedHashMap<>(graph.size() * 2);
        Map<String, String> criticalParent = new LinkedHashMap<>(graph.size() * 2);

        String terminalNode = null;
        long maxProjectDuration = -1L;

        for (String nodeId : topoOrder) {
            DagNode node = graph.requireNode(nodeId);
            long bestStart = 0L;
            String bestParent = null;
            boolean hasParent = false;

            for (String parentId : graph.dependenciesOf(nodeId)) {
                long parentFinish = earliestFinish.get(parentId);
                if (!hasParent || parentFinish > bestStart) {
                    bestStart = parentFinish;
                    bestParent = parentId;
                    hasParent = true;
                }
            }

            long finish = bestStart + node.estimatedDurationMs();
            earliestStart.put(nodeId, bestStart);
            earliestFinish.put(nodeId, finish);
            if (bestParent != null) {
                criticalParent.put(nodeId, bestParent);
            }

            if (terminalNode == null || finish > maxProjectDuration) {
                maxProjectDuration = finish;
                terminalNode = nodeId;
            }
        }

        // Reverse pass for latest finish / slack
        Map<String, Long> latestFinish = new LinkedHashMap<>(graph.size() * 2);
        Map<String, Long> slack = new LinkedHashMap<>(graph.size() * 2);

        for (int i = topoOrder.size() - 1; i >= 0; i--) {
            String nodeId = topoOrder.get(i);
            DagNode node = graph.requireNode(nodeId);
            List<String> dependents = graph.dependentsOf(nodeId);

            long lf;
            if (dependents.isEmpty()) {
                lf = maxProjectDuration;
            } else {
                lf = Long.MAX_VALUE;
                for (String dependentId : dependents) {
                    long dependentDuration = graph.requireNode(dependentId).estimatedDurationMs();
                    long dependentLatestStart = latestFinish.get(dependentId) - dependentDuration;
                    lf = Math.min(lf, dependentLatestStart);
                }
            }
            latestFinish.put(nodeId, lf);
            long ls = lf - node.estimatedDurationMs();
            slack.put(nodeId, ls - earliestStart.get(nodeId));
        }

        List<String> path = new ArrayList<>();
        String cursor = terminalNode;
        while (cursor != null) {
            path.add(cursor);
            cursor = criticalParent.get(cursor);
        }
        Collections.reverse(path);

        return new CriticalPathResult(path, maxProjectDuration, earliestStart, earliestFinish, slack);
    }
}
