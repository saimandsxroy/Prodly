package com.cloudforge.fluxcore.dag;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KahnTopologicalSchedulerTest {

    @Test
    void emptyGraphProducesNoWavesAndCompletesImmediately() {
        DagGraph empty = DagGraph.empty();
        assertEquals(List.of(), KahnTopologicalScheduler.computeExecutionWaves(empty));

        KahnTopologicalScheduler scheduler = new KahnTopologicalScheduler(empty);
        assertTrue(scheduler.getReadyNodes().isEmpty());
        assertTrue(scheduler.isAllCompleted());
        assertEquals(0, scheduler.totalNodes());
    }

    @Test
    void diamondDagProducesConcurrentMiddleWaveAndIncrementalUnblocking() {
        DagGraph diamond = DagGraph.fromNodes(List.of(
                new DagNode("build", "BUILD", 1000, Set.of()),
                new DagNode("deploy-east", "DEPLOY", 2000, Set.of("build")),
                new DagNode("deploy-west", "DEPLOY", 2500, Set.of("build")),
                new DagNode("probe-global", "PROBE", 500, Set.of("deploy-east", "deploy-west"))
        ));

        List<List<String>> waves = KahnTopologicalScheduler.computeExecutionWaves(diamond);
        assertEquals(List.of(
                List.of("build"),
                List.of("deploy-east", "deploy-west"),
                List.of("probe-global")
        ), waves);

        KahnTopologicalScheduler scheduler = new KahnTopologicalScheduler(diamond);
        assertEquals(List.of("build"), scheduler.getReadyNodes());
        assertEquals(Set.of("deploy-east", "deploy-west", "probe-global"), scheduler.getPendingNodes());

        assertThrows(IllegalStateException.class, () -> scheduler.markCompleted("deploy-east"));

        List<String> afterBuild = scheduler.markCompleted("build");
        assertEquals(List.of("deploy-east", "deploy-west"), afterBuild);
        assertFalse(scheduler.isAllCompleted());

        List<String> afterEast = scheduler.markCompleted("deploy-east");
        assertTrue(afterEast.isEmpty());
        assertEquals(1, scheduler.remainingInDegree("probe-global"));

        List<String> afterWest = scheduler.markCompleted("deploy-west");
        assertEquals(List.of("probe-global"), afterWest);
        assertEquals(0, scheduler.remainingInDegree("probe-global"));

        assertTrue(scheduler.markCompleted("probe-global").isEmpty());
        assertTrue(scheduler.isAllCompleted());
        assertEquals(4, scheduler.completedCount());

        assertThrows(IllegalStateException.class, () -> scheduler.markCompleted("build"));
        assertThrows(IllegalArgumentException.class, () -> scheduler.markCompleted("non-existent"));
    }

    @Test
    void cyclicGraphThrowsTypedCyclicDagException() {
        DagGraph cyclic = DagGraph.builder()
                .addNode("a", 10)
                .addNode("b", 10)
                .addEdge("a", "b")
                .addEdge("b", "a")
                .build();

        assertThrows(CyclicDagException.class, () -> new KahnTopologicalScheduler(cyclic));
        assertThrows(CyclicDagException.class, () -> KahnTopologicalScheduler.computeExecutionWaves(cyclic));
    }
}
