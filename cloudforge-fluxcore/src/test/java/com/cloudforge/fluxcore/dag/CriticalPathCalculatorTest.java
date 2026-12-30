package com.cloudforge.fluxcore.dag;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CriticalPathCalculatorTest {

    @Test
    void emptyGraphHasZeroCriticalPath() {
        CriticalPathCalculator.CriticalPathResult result = CriticalPathCalculator.calculate(DagGraph.empty());
        assertTrue(result.criticalPath().isEmpty());
        assertEquals(0L, result.totalDurationMs());
    }

    @Test
    void diamondDagIdentifiesLongestBranchAndSlack() {
        DagGraph graph = DagGraph.builder()
                .addNode("build", "BUILD", 1_000)
                .addNode("fast-unit-test", "PROBE", 500)
                .addNode("slow-integration-test", "PROBE", 3_500)
                .addNode("deploy", "DEPLOY", 2_000)
                .addEdge("build", "fast-unit-test")
                .addEdge("build", "slow-integration-test")
                .addEdge("fast-unit-test", "deploy")
                .addEdge("slow-integration-test", "deploy")
                .build();

        CriticalPathCalculator.CriticalPathResult result = CriticalPathCalculator.calculate(graph);

        assertEquals(List.of("build", "slow-integration-test", "deploy"), result.criticalPath());
        assertEquals(6_500L, result.totalDurationMs());
        assertEquals(0L, result.slackMs().get("build"));
        assertEquals(0L, result.slackMs().get("slow-integration-test"));
        assertEquals(0L, result.slackMs().get("deploy"));
        assertEquals(3_000L, result.slackMs().get("fast-unit-test"));
        assertEquals(4_500L, result.earliestStartMs().get("deploy"));
        assertEquals(6_500L, result.earliestFinishMs().get("deploy"));
    }

    @Test
    void disconnectedGraphSelectsLongestComponent() {
        DagGraph graph = DagGraph.builder()
                .addNode("short-1", 100)
                .addNode("short-2", 200)
                .addEdge("short-1", "short-2")
                .addNode("long-1", 500)
                .addNode("long-2", 700)
                .addEdge("long-1", "long-2")
                .build();

        CriticalPathCalculator.CriticalPathResult result = CriticalPathCalculator.calculate(graph);
        assertEquals(List.of("long-1", "long-2"), result.criticalPath());
        assertEquals(1_200L, result.totalDurationMs());
    }
}
