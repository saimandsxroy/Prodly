package com.cloudforge.controlplane.domain;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeStateMachineTest {

    private final NodeStateMachine fsm = new NodeStateMachine();

    @Test
    void enforcesLifecycleAndRejectsStaleTokensOrTerminalMutations() {
        Instant now = Instant.parse("2026-12-30T12:00:00Z");
        NodeState state = new NodeState.Pending();

        state = fsm.transition(state, new NodeEvent.Enqueue(now));
        assertEquals(NodeStatus.QUEUED, state.status());

        state = fsm.transition(state, new NodeEvent.Dispatch("worker-1", 1L, now.plusSeconds(1)));
        assertEquals(NodeStatus.RUNNING, state.status());

        final NodeState running = state;
        assertThrows(
                IllegalStateTransitionException.class,
                () -> fsm.transition(running, new NodeEvent.CompleteSucceeded(99L, now.plusSeconds(2))));

        state = fsm.transition(state, new NodeEvent.ScheduleRetry(1L, "Worker crashed", now.plusSeconds(3), now.plusSeconds(2)));
        assertEquals(NodeStatus.RETRYING, state.status());

        final NodeState retrying = state;
        assertThrows(
                IllegalStateTransitionException.class,
                () -> fsm.transition(retrying, new NodeEvent.Dispatch("worker-2", 1L, now.plusSeconds(4))));

        state = fsm.transition(state, new NodeEvent.Dispatch("worker-2", 2L, now.plusSeconds(4)));
        assertEquals(NodeStatus.RUNNING, state.status());

        state = fsm.transition(state, new NodeEvent.CompleteSucceeded(2L, now.plusSeconds(5)));
        assertEquals(NodeStatus.SUCCEEDED, state.status());
        assertTrue(state.isTerminal());

        final NodeState succeeded = state;
        assertThrows(
                IllegalStateTransitionException.class,
                () -> fsm.transition(succeeded, new NodeEvent.CompleteFailed(2L, "Late zombie fail", now.plusSeconds(6))));
    }
}
