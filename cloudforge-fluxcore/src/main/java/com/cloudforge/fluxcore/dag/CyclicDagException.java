package com.cloudforge.fluxcore.dag;

import java.util.List;
import java.util.Objects;

/**
 * Thrown when cycle detection identifies a directed cycle inside a {@link DagGraph}.
 */
public class CyclicDagException extends RuntimeException {

    private final List<String> cyclePath;

    public CyclicDagException(List<String> cyclePath) {
        super("Cycle detected in DAG: " + String.join(" -> ", Objects.requireNonNull(cyclePath, "cyclePath must not be null")));
        this.cyclePath = List.copyOf(cyclePath);
    }

    /**
     * Returns the exact sequence of node IDs forming the cycle, starting and ending with the repeated node.
     */
    public List<String> getCyclePath() {
        return cyclePath;
    }
}
