package com.cloudforge.fluxcore.dag;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Performs 3-color iterative depth-first search ({@code WHITE}, {@code GRAY}, {@code BLACK})
 * to detect directed cycles in $O(V + E)$ time without recursion stack limits.
 */
public final class CycleDetector {

    private enum Color {
        WHITE,
        GRAY,
        BLACK
    }

    private record DfsFrame(String nodeId, Iterator<String> neighbors) {
    }

    private CycleDetector() {
    }

    /**
     * Validates that the graph is acyclic, throwing {@link CyclicDagException} with the exact cycle path otherwise.
     */
    public static void validateAcyclic(DagGraph graph) {
        findCycle(graph).ifPresent(cycle -> {
            throw new CyclicDagException(cycle);
        });
    }

    /**
     * Inspects {@code graph} and returns the exact cycle path (e.g. {@code ["A", "B", "A"]}) if present.
     */
    public static Optional<List<String>> findCycle(DagGraph graph) {
        Objects.requireNonNull(graph, "graph must not be null");
        if (graph.isEmpty()) {
            return Optional.empty();
        }

        Map<String, Color> colors = new HashMap<>(graph.size() * 2);
        Map<String, String> parent = new HashMap<>(graph.size() * 2);
        for (String nodeId : graph.nodeIds()) {
            colors.put(nodeId, Color.WHITE);
        }

        Deque<DfsFrame> stack = new ArrayDeque<>();

        for (String startNode : graph.nodeIds()) {
            if (colors.get(startNode) != Color.WHITE) {
                continue;
            }

            colors.put(startNode, Color.GRAY);
            stack.push(new DfsFrame(startNode, graph.dependentsOf(startNode).iterator()));

            while (!stack.isEmpty()) {
                DfsFrame frame = stack.peek();
                String current = frame.nodeId();

                if (!frame.neighbors().hasNext()) {
                    colors.put(current, Color.BLACK);
                    stack.pop();
                    continue;
                }

                String next = frame.neighbors().next();
                Color nextColor = colors.get(next);

                if (nextColor == Color.GRAY) {
                    return Optional.of(reconstructCycle(current, next, parent));
                }
                if (nextColor == Color.WHITE) {
                    parent.put(next, current);
                    colors.put(next, Color.GRAY);
                    stack.push(new DfsFrame(next, graph.dependentsOf(next).iterator()));
                }
            }
        }

        return Optional.empty();
    }

    private static List<String> reconstructCycle(String current, String cycleEntry, Map<String, String> parent) {
        List<String> pathBetween = new ArrayList<>();
        String cursor = current;
        while (!cursor.equals(cycleEntry)) {
            pathBetween.add(cursor);
            cursor = parent.get(cursor);
            if (cursor == null) {
                break;
            }
        }
        Collections.reverse(pathBetween);

        List<String> cycle = new ArrayList<>(pathBetween.size() + 2);
        cycle.add(cycleEntry);
        cycle.addAll(pathBetween);
        cycle.add(cycleEntry);
        return List.copyOf(cycle);
    }
}
