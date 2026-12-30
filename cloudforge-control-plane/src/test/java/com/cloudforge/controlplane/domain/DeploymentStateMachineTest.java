package com.cloudforge.controlplane.domain;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeploymentStateMachineTest {

    private final DeploymentStateMachine fsm = new DeploymentStateMachine();

    @Test
    void happyPathTransitionsThroughLive() {
        Instant now = Instant.parse("2026-12-30T12:00:00Z");
        DeploymentState state = new DeploymentState.Queued(now);
        assertFalse(state.isTerminal());

        state = fsm.requireTransition(state, new DeploymentEvent.StartBuild("worker-1", 10L, now.plusSeconds(1)));
        assertEquals(DeploymentStatus.BUILDING, state.status());

        state = fsm.requireTransition(state, new DeploymentEvent.BuildSucceeded("localhost:5050/app:v1", 10L, now.plusSeconds(5)));
        assertEquals(DeploymentStatus.DEPLOYING, state.status());

        state = fsm.requireTransition(state, new DeploymentEvent.DeploySucceeded("http://app.local:30080", 10L, now.plusSeconds(10)));
        assertEquals(DeploymentStatus.PROBING, state.status());

        state = fsm.requireTransition(state, new DeploymentEvent.ProbeSucceeded("https://app.cloudforge.local", now.plusSeconds(12)));
        assertEquals(DeploymentStatus.LIVE, state.status());
        assertTrue(state.isTerminal());
    }

    @Test
    void rejectsStaleFencingTokenAndTerminalMutations() {
        Instant now = Instant.parse("2026-12-30T12:00:00Z");
        DeploymentState building = new DeploymentState.Building("worker-2", 42L, now);

        DeploymentTransitionResult stale = fsm.transition(
                building,
                new DeploymentEvent.BuildSucceeded("localhost:5050/app:stale", 41L, now.plusSeconds(2)));
        assertFalse(stale.isAllowed());
        assertInstanceOf(DeploymentTransitionResult.Rejected.class, stale);

        DeploymentState cancelled = fsm.requireTransition(
                building,
                new DeploymentEvent.CancelRequested("User aborted", now.plusSeconds(3)));
        assertEquals(DeploymentStatus.CANCELLED, cancelled.status());
        assertTrue(cancelled.isTerminal());

        assertThrows(
                IllegalStateException.class,
                () -> fsm.requireTransition(cancelled, new DeploymentEvent.StartBuild("worker-3", 43L, now.plusSeconds(4))));
    }

    @Test
    void dagNodeEntityEnforcesMonotonicFencingTokens() {
        UUID runId = UUID.randomUUID();
        DagNodeEntity node = new DagNodeEntity(
                UUID.randomUUID(),
                runId,
                "build-image",
                "BUILD",
                "READY",
                List.of(),
                3);

        Instant now = Instant.now();
        node.claimExecution("worker-1", 5L, now);
        assertEquals(5L, node.getFencingToken());
        assertEquals(1, node.getAttempt());
        assertTrue(node.acceptsFencingToken(5L));
        assertFalse(node.acceptsFencingToken(4L));

        assertThrows(IllegalStateException.class, () -> node.claimExecution("worker-2", 5L, now.plusSeconds(1)));
        assertThrows(IllegalStateException.class, () -> node.claimExecution("worker-2", 3L, now.plusSeconds(1)));

        node.claimExecution("worker-2", 6L, now.plusSeconds(2));
        assertEquals(6L, node.getFencingToken());
        assertEquals("worker-2", node.getAssignedWorkerId());
        assertFalse(node.acceptsFencingToken(5L));
        assertTrue(node.acceptsFencingToken(6L));
    }
}
