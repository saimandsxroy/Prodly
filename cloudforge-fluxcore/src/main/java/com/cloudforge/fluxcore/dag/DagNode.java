package com.cloudforge.fluxcore.dag;

import java.util.Objects;
import java.util.Set;

/**
 * Immutable representation of a node inside a FluxCore execution DAG.
 *
 * @param id unique non-blank identifier for the node within a DAG
 * @param stepType logical step classification (e.g., BUILD, DEPLOY, PROBE, ROLLBACK)
 * @param estimatedDurationMs non-negative estimated execution duration in milliseconds
 * @param dependencies immutable set of upstream prerequisite node IDs
 */
public record DagNode(
        String id,
        String stepType,
        long estimatedDurationMs,
        Set<String> dependencies
) {
    public DagNode {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("DagNode id must not be null or blank");
        }
        if (stepType == null || stepType.isBlank()) {
            throw new IllegalArgumentException("DagNode stepType must not be null or blank");
        }
        if (estimatedDurationMs < 0) {
            throw new IllegalArgumentException("DagNode estimatedDurationMs must be >= 0, got: " + estimatedDurationMs);
        }
        Objects.requireNonNull(dependencies, "DagNode dependencies must not be null");
        for (String dep : dependencies) {
            if (dep == null || dep.isBlank()) {
                throw new IllegalArgumentException("Dependency ID must not be null or blank for node: " + id);
            }
        }
        dependencies = Set.copyOf(dependencies);
    }

    public DagNode(String id, long estimatedDurationMs) {
        this(id, "GENERIC", estimatedDurationMs, Set.of());
    }

    public DagNode(String id, String stepType, long estimatedDurationMs) {
        this(id, stepType, estimatedDurationMs, Set.of());
    }
}
