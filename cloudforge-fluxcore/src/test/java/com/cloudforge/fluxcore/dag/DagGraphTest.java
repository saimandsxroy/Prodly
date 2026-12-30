package com.cloudforge.fluxcore.dag;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagGraphTest {

    @Test
    void buildsFromNodesAndValidatesConstraints() {
        DagNode build = new DagNode("build", "BUILD", 1200, Set.of());
        DagNode deploy = new DagNode("deploy", "DEPLOY", 800, Set.of("build"));

        DagGraph graph = DagGraph.fromNodes(List.of(build, deploy));
        assertEquals(2, graph.size());
        assertEquals(List.of("deploy"), graph.dependentsOf("build"));
        assertEquals(List.of("build"), graph.dependenciesOf("deploy"));
        assertEquals(0, graph.inDegree("build"));
        assertEquals(1, graph.outDegree("build"));
        assertTrue(graph.containsNode("deploy"));
    }

    @Test
    void rejectsInvalidNodesAndUnknownEdges() {
        assertThrows(IllegalArgumentException.class, () -> new DagNode(" ", 100));
        assertThrows(IllegalArgumentException.class, () -> new DagNode("a", -1));

        assertThrows(IllegalArgumentException.class, () -> DagGraph.builder()
                .addNode("a", 10)
                .addNode("a", 20)
                .build());

        assertThrows(IllegalArgumentException.class, () -> DagGraph.builder()
                .addNode("a", 10)
                .addEdge("a", "missing")
                .build());
    }
}
