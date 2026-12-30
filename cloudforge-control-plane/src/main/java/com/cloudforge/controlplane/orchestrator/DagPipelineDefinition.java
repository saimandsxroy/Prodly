package com.cloudforge.controlplane.orchestrator;

import com.cloudforge.fluxcore.dag.DagGraph;
import com.cloudforge.fluxcore.dag.DagNode;

import java.util.List;
import java.util.Set;

/**
 * Defines pipeline DAG topologies and constructs {@link DagGraph} instances for FluxCore.
 */
public final class DagPipelineDefinition {

    public record NodeSpec(
            String nodeKey,
            String stepType,
            long estimatedDurationMs,
            List<String> dependsOn
    ) {
        public NodeSpec {
            if (nodeKey == null || nodeKey.isBlank()) {
                throw new IllegalArgumentException("nodeKey must not be blank");
            }
            if (stepType == null || stepType.isBlank()) {
                throw new IllegalArgumentException("stepType must not be blank");
            }
            if (estimatedDurationMs < 0) {
                throw new IllegalArgumentException("estimatedDurationMs must be >= 0");
            }
            dependsOn = dependsOn == null ? List.of() : List.copyOf(dependsOn);
        }
    }

    private DagPipelineDefinition() {
    }

    /**
     * Default 9-node CloudForge deployment DAG:
     * {@code CLONE -> DETECT_STACK -> [RUN_TESTS, SECURITY_SCAN] -> BUILD_IMAGE -> PUSH_IMAGE -> DEPLOY_K8S -> HEALTH_CHECK -> ACTIVATE_RELEASE}.
     */
    public static List<NodeSpec> defaultPipeline() {
        return List.of(
                new NodeSpec("CLONE", "BUILD", 1_500L, List.of()),
                new NodeSpec("DETECT_STACK", "BUILD", 1_000L, List.of("CLONE")),
                new NodeSpec("RUN_TESTS", "BUILD", 4_000L, List.of("DETECT_STACK")),
                new NodeSpec("SECURITY_SCAN", "BUILD", 3_000L, List.of("DETECT_STACK")),
                new NodeSpec("BUILD_IMAGE", "BUILD", 5_000L, List.of("RUN_TESTS", "SECURITY_SCAN")),
                new NodeSpec("PUSH_IMAGE", "BUILD", 2_500L, List.of("BUILD_IMAGE")),
                new NodeSpec("DEPLOY_K8S", "DEPLOY", 3_000L, List.of("PUSH_IMAGE")),
                new NodeSpec("HEALTH_CHECK", "PROBE", 2_000L, List.of("DEPLOY_K8S")),
                new NodeSpec("ACTIVATE_RELEASE", "DEPLOY", 1_000L, List.of("HEALTH_CHECK"))
        );
    }

    public static DagGraph toDagGraph(List<NodeSpec> specs) {
        List<DagNode> nodes = specs.stream()
                .map(spec -> new DagNode(
                        spec.nodeKey(),
                        spec.stepType(),
                        spec.estimatedDurationMs(),
                        Set.copyOf(spec.dependsOn())))
                .toList();
        return DagGraph.fromNodes(nodes);
    }
}
