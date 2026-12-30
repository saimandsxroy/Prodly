package com.cloudforge.fluxcore.dag;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CycleDetectorTest {

    @Test
    void emptyGraphHasNoCycle() {
        DagGraph empty = DagGraph.empty();
        assertTrue(CycleDetector.findCycle(empty).isEmpty());
        CycleDetector.validateAcyclic(empty);
    }

    @Test
    void diamondDagIsAcyclic() {
        DagGraph diamond = DagGraph.builder()
                .addNode("A", "BUILD", 100)
                .addNode("B", "DEPLOY", 200)
                .addNode("C", "PROBE", 150)
                .addNode("D", "ROLLBACK", 50)
                .addEdge("A", "B")
                .addEdge("A", "C")
                .addEdge("B", "D")
                .addEdge("C", "D")
                .build();

        assertTrue(CycleDetector.findCycle(diamond).isEmpty());
        CycleDetector.validateAcyclic(diamond);
    }

    @Test
    void selfLoopReturnsExactCyclePathAndThrows() {
        DagGraph selfLoop = DagGraph.builder()
                .addNode("node-self", 100)
                .addEdge("node-self", "node-self")
                .build();

        Optional<List<String>> cycle = CycleDetector.findCycle(selfLoop);
        assertTrue(cycle.isPresent());
        assertEquals(List.of("node-self", "node-self"), cycle.get());

        CyclicDagException ex = assertThrows(CyclicDagException.class, () -> CycleDetector.validateAcyclic(selfLoop));
        assertEquals(List.of("node-self", "node-self"), ex.getCyclePath());
    }

    @Test
    void multiNodeCycleExcludesNonCyclePrefix() {
        DagGraph graph = DagGraph.builder()
                .addNode("entry", 10)
                .addNode("a", 10)
                .addNode("b", 10)
                .addNode("c", 10)
                .addNode("leaf", 10)
                .addEdge("entry", "a")
                .addEdge("a", "b")
                .addEdge("b", "c")
                .addEdge("c", "a")
                .addEdge("c", "leaf")
                .build();

        CyclicDagException ex = assertThrows(CyclicDagException.class, () -> CycleDetector.validateAcyclic(graph));
        List<String> cycle = ex.getCyclePath();
        assertEquals(4, cycle.size());
        assertEquals(cycle.getFirst(), cycle.getLast());
        assertFalse(cycle.contains("entry"));
        assertFalse(cycle.contains("leaf"));
        assertEquals(Set.of("a", "b", "c"), Set.copyOf(cycle));
    }

    @Test
    void deepLinearChainDoesNotOverflowStack() {
        DagGraph.Builder builder = DagGraph.builder();
        int depth = 2_500;
        for (int i = 0; i < depth; i++) {
            builder.addNode("n-" + i, 1);
            if (i > 0) {
                builder.addEdge("n-" + (i - 1), "n-" + i);
            }
        }
        DagGraph deep = builder.build();
        assertTrue(CycleDetector.findCycle(deep).isEmpty());
    }

    @Test
    void diamondWithBackEdgeToRootReturnsExactCycle() {
        DagGraph graph = DagGraph.builder()
                .addNode("root", 10)
                .addNode("left", 10)
                .addNode("right", 10)
                .addNode("merge", 10)
                .addEdge("root", "left")
                .addEdge("root", "right")
                .addEdge("left", "merge")
                .addEdge("right", "merge")
                .addEdge("merge", "root")
                .build();

        CyclicDagException ex = assertThrows(CyclicDagException.class, () -> CycleDetector.validateAcyclic(graph));
        List<String> cycle = ex.getCyclePath();
        assertEquals(4, cycle.size());
        assertEquals(cycle.getFirst(), cycle.getLast());
        assertTrue(cycle.contains("root"));
        assertTrue(cycle.contains("merge"));
    }

    @Test
    void disconnectedGraphWithCycleInSecondComponentDetectsCycle() {
        DagGraph graph = DagGraph.builder()
                .addNode("ok-1", 10)
                .addNode("ok-2", 10)
                .addEdge("ok-1", "ok-2")
                .addNode("c-1", 10)
                .addNode("c-2", 10)
                .addNode("c-3", 10)
                .addNode("c-4", 10)
                .addEdge("c-1", "c-2")
                .addEdge("c-2", "c-3")
                .addEdge("c-3", "c-4")
                .addEdge("c-4", "c-2")
                .build();

        CyclicDagException ex = assertThrows(CyclicDagException.class, () -> CycleDetector.validateAcyclic(graph));
        List<String> cycle = ex.getCyclePath();
        assertEquals(4, cycle.size());
        assertEquals("c-2", cycle.getFirst());
        assertEquals("c-2", cycle.getLast());
        assertFalse(cycle.contains("ok-1"));
        assertFalse(cycle.contains("c-1"));
    }
}
