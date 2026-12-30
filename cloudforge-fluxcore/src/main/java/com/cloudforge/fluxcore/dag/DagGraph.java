package com.cloudforge.fluxcore.dag;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * Immutable directed graph model for FluxCore execution pipelines.
 * Edges point from upstream prerequisite node to downstream dependent node.
 */
public final class DagGraph {

    private final Map<String, DagNode> nodes;
    private final Map<String, List<String>> dependents;
    private final Map<String, List<String>> dependencies;

    private DagGraph(
            Map<String, DagNode> nodes,
            Map<String, List<String>> dependents,
            Map<String, List<String>> dependencies) {
        this.nodes = Collections.unmodifiableMap(nodes);
        this.dependents = Collections.unmodifiableMap(dependents);
        this.dependencies = Collections.unmodifiableMap(dependencies);
    }

    public static DagGraph empty() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builds a DagGraph from a collection of {@link DagNode} definitions using each node's dependency set.
     */
    public static DagGraph fromNodes(Collection<DagNode> dagNodes) {
        Objects.requireNonNull(dagNodes, "dagNodes must not be null");
        Builder builder = builder();
        for (DagNode node : dagNodes) {
            builder.addNode(node);
        }
        for (DagNode node : dagNodes) {
            for (String depId : node.dependencies()) {
                builder.addEdge(depId, node.id());
            }
        }
        return builder.build();
    }

    public boolean isEmpty() {
        return nodes.isEmpty();
    }

    public int size() {
        return nodes.size();
    }

    public boolean containsNode(String nodeId) {
        return nodeId != null && nodes.containsKey(nodeId);
    }

    public Optional<DagNode> findNode(String nodeId) {
        return Optional.ofNullable(nodes.get(nodeId));
    }

    public DagNode requireNode(String nodeId) {
        DagNode node = nodes.get(nodeId);
        if (node == null) {
            throw new IllegalArgumentException("Unknown DAG node: " + nodeId);
        }
        return node;
    }

    public Collection<DagNode> nodes() {
        return nodes.values();
    }

    public Set<String> nodeIds() {
        return nodes.keySet();
    }

    /**
     * Returns immutable sorted list of downstream node IDs that depend on {@code nodeId}.
     */
    public List<String> dependentsOf(String nodeId) {
        requireNode(nodeId);
        return dependents.get(nodeId);
    }

    /**
     * Returns immutable sorted list of upstream prerequisite node IDs that {@code nodeId} depends on.
     */
    public List<String> dependenciesOf(String nodeId) {
        requireNode(nodeId);
        return dependencies.get(nodeId);
    }

    public int inDegree(String nodeId) {
        return dependenciesOf(nodeId).size();
    }

    public int outDegree(String nodeId) {
        return dependentsOf(nodeId).size();
    }

    public static final class Builder {
        private final Map<String, DagNode> rawNodes = new LinkedHashMap<>();
        private final Map<String, Set<String>> rawDependents = new LinkedHashMap<>();
        private final Map<String, Set<String>> rawDependencies = new LinkedHashMap<>();

        public Builder addNode(DagNode node) {
            Objects.requireNonNull(node, "node must not be null");
            if (rawNodes.containsKey(node.id())) {
                throw new IllegalArgumentException("Duplicate DAG node id: " + node.id());
            }
            rawNodes.put(node.id(), node);
            rawDependents.putIfAbsent(node.id(), new TreeSet<>());
            rawDependencies.putIfAbsent(node.id(), new TreeSet<>());
            return this;
        }

        public Builder addNode(String id, long estimatedDurationMs) {
            return addNode(new DagNode(id, estimatedDurationMs));
        }

        public Builder addNode(String id, String stepType, long estimatedDurationMs) {
            return addNode(new DagNode(id, stepType, estimatedDurationMs));
        }

        /**
         * Adds a directed execution dependency edge {@code upstreamId -> downstreamId}.
         */
        public Builder addEdge(String upstreamId, String downstreamId) {
            if (upstreamId == null || upstreamId.isBlank()) {
                throw new IllegalArgumentException("upstreamId must not be null or blank");
            }
            if (downstreamId == null || downstreamId.isBlank()) {
                throw new IllegalArgumentException("downstreamId must not be null or blank");
            }
            rawDependents.computeIfAbsent(upstreamId, ignored -> new TreeSet<>()).add(downstreamId);
            rawDependencies.computeIfAbsent(downstreamId, ignored -> new TreeSet<>()).add(upstreamId);
            return this;
        }

        public DagGraph build() {
            // Validate all edges reference registered nodes and synchronize DagNode.dependencies
            for (Map.Entry<String, Set<String>> entry : rawDependents.entrySet()) {
                String upstream = entry.getKey();
                if (!rawNodes.containsKey(upstream)) {
                    throw new IllegalArgumentException("Edge references unknown upstream node: " + upstream);
                }
                for (String downstream : entry.getValue()) {
                    if (!rawNodes.containsKey(downstream)) {
                        throw new IllegalArgumentException("Edge references unknown downstream node: " + downstream);
                    }
                }
            }

            Map<String, DagNode> normalizedNodes = new LinkedHashMap<>();
            Map<String, List<String>> frozenDependents = new LinkedHashMap<>();
            Map<String, List<String>> frozenDependencies = new LinkedHashMap<>();

            for (Map.Entry<String, DagNode> entry : rawNodes.entrySet()) {
                String id = entry.getKey();
                DagNode original = entry.getValue();

                Set<String> mergedDeps = new LinkedHashSet<>(rawDependencies.getOrDefault(id, Set.of()));
                for (String nodeDep : original.dependencies()) {
                    if (!rawNodes.containsKey(nodeDep)) {
                        throw new IllegalArgumentException(
                                "Node " + id + " declares unknown dependency: " + nodeDep);
                    }
                    mergedDeps.add(nodeDep);
                    rawDependents.computeIfAbsent(nodeDep, ignored -> new TreeSet<>()).add(id);
                }

                TreeSet<String> sortedDeps = new TreeSet<>(mergedDeps);
                DagNode normalized = new DagNode(
                        original.id(),
                        original.stepType(),
                        original.estimatedDurationMs(),
                        sortedDeps);
                normalizedNodes.put(id, normalized);
                frozenDependencies.put(id, List.copyOf(sortedDeps));
            }

            for (String id : rawNodes.keySet()) {
                TreeSet<String> sortedOuts = new TreeSet<>(rawDependents.getOrDefault(id, Set.of()));
                frozenDependents.put(id, List.copyOf(sortedOuts));
            }

            return new DagGraph(normalizedNodes, frozenDependents, frozenDependencies);
        }
    }
}
