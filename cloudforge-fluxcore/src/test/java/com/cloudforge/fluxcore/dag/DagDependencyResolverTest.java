package com.cloudforge.fluxcore.dag;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DagDependencyResolverTest {

    @Test
    void resolvesReadyUnblockedChildrenAndFullCompletion() {
        List<DagNode> nodes = List.of(
                new DagNode("clone", "BUILD", 100, Set.of()),
                new DagNode("tests", "BUILD", 200, Set.of("clone")),
                new DagNode("scan", "BUILD", 150, Set.of("clone")),
                new DagNode("build", "BUILD", 300, Set.of("tests", "scan"))
        );

        DagDependencyResolver.ResolutionResult afterClone =
                DagDependencyResolver.resolve(nodes, Set.of("clone"));
        assertEquals(List.of("scan", "tests"), afterClone.readyNodeIds());
        assertFalse(afterClone.allCompleted());

        DagDependencyResolver.ResolutionResult afterTestsOnly =
                DagDependencyResolver.resolve(nodes, Set.of("clone", "tests"));
        assertEquals(List.of("scan"), afterTestsOnly.readyNodeIds());
        assertFalse(afterTestsOnly.allCompleted());

        DagDependencyResolver.ResolutionResult afterBothBranches =
                DagDependencyResolver.resolve(nodes, Set.of("clone", "tests", "scan"));
        assertEquals(List.of("build"), afterBothBranches.readyNodeIds());
        assertFalse(afterBothBranches.allCompleted());

        DagDependencyResolver.ResolutionResult allDone =
                DagDependencyResolver.resolve(nodes, Set.of("clone", "tests", "scan", "build"));
        assertTrue(allDone.readyNodeIds().isEmpty());
        assertTrue(allDone.allCompleted());
        assertEquals(List.of("clone", "scan", "tests", "build"), allDone.topologicalOrder());
    }

    @Test
    void throwsCyclicDagExceptionWhenCycleExists() {
        List<DagNode> cyclic = List.of(
                new DagNode("a", "BUILD", 100, Set.of("b")),
                new DagNode("b", "BUILD", 100, Set.of("a"))
        );
        assertThrows(CyclicDagException.class, () -> DagDependencyResolver.resolve(cyclic, Set.of()));
    }
}
