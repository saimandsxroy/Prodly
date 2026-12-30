package com.cloudforge.controlplane.domain;

import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Pure deterministic finite-state machine governing {@code dag_nodes} execution lifecycle:
 * {@code PENDING -> QUEUED -> RUNNING -> SUCCEEDED / FAILED / RETRYING / CANCELLED}.
 */
@Component
public class NodeStateMachine {

    public NodeState transition(NodeState current, NodeEvent event) {
        Objects.requireNonNull(current, "current state must not be null");
        Objects.requireNonNull(event, "event must not be null");

        return switch (current) {
            case NodeState.Pending ignored -> switch (event) {
                case NodeEvent.Enqueue e -> new NodeState.Queued(e.occurredAt());
                case NodeEvent.Cancel e -> new NodeState.Cancelled(e.reason(), e.occurredAt());
                default -> throw reject(current, event, "PENDING nodes only transition to QUEUED or CANCELLED");
            };

            case NodeState.Queued ignored -> switch (event) {
                case NodeEvent.Dispatch e -> new NodeState.Running(e.workerId(), e.fencingToken(), e.occurredAt());
                case NodeEvent.ScheduleRetry e -> new NodeState.Retrying(e.fencingToken(), e.reason(), e.nextRetryAt());
                case NodeEvent.Cancel e -> new NodeState.Cancelled(e.reason(), e.occurredAt());
                default -> throw reject(current, event, "QUEUED nodes only transition via Dispatch, ScheduleRetry, or Cancel");
            };

            case NodeState.Running r -> switch (event) {
                case NodeEvent.CompleteSucceeded e when e.fencingToken() == r.fencingToken() ->
                        new NodeState.Succeeded(e.fencingToken(), e.occurredAt());
                case NodeEvent.CompleteSucceeded e ->
                        throw reject(current, event,
                                "Stale fencing token " + e.fencingToken() + " != active " + r.fencingToken());
                case NodeEvent.ScheduleRetry e when e.fencingToken() == r.fencingToken() ->
                        new NodeState.Retrying(e.fencingToken(), e.reason(), e.nextRetryAt());
                case NodeEvent.ScheduleRetry e ->
                        throw reject(current, event,
                                "Stale fencing token " + e.fencingToken() + " != active " + r.fencingToken());
                case NodeEvent.CompleteFailed e when e.fencingToken() == r.fencingToken() ->
                        new NodeState.Failed(e.fencingToken(), e.reason(), e.occurredAt());
                case NodeEvent.CompleteFailed e ->
                        throw reject(current, event,
                                "Stale fencing token " + e.fencingToken() + " != active " + r.fencingToken());
                case NodeEvent.Cancel e -> new NodeState.Cancelled(e.reason(), e.occurredAt());
                default -> throw reject(current, event, "Invalid event in RUNNING state");
            };

            case NodeState.Retrying r -> switch (event) {
                case NodeEvent.Enqueue e -> new NodeState.Queued(e.occurredAt());
                case NodeEvent.Dispatch e when e.fencingToken() > r.lastFencingToken() ->
                        new NodeState.Running(e.workerId(), e.fencingToken(), e.occurredAt());
                case NodeEvent.Dispatch e ->
                        throw reject(current, event,
                                "Retry dispatch must advance fencing token beyond " + r.lastFencingToken());
                case NodeEvent.CompleteFailed e -> new NodeState.Failed(e.fencingToken(), e.reason(), e.occurredAt());
                case NodeEvent.Cancel e -> new NodeState.Cancelled(e.reason(), e.occurredAt());
                default -> throw reject(current, event, "Invalid event in RETRYING state");
            };

            case NodeState.Succeeded ignored ->
                    throw reject(current, event, "SUCCEEDED is a terminal node state");

            case NodeState.Failed ignored ->
                    throw reject(current, event, "FAILED is a terminal node state");

            case NodeState.Cancelled ignored ->
                    throw reject(current, event, "CANCELLED is a terminal node state");
        };
    }

    /**
     * Validates a direct status-level transition for persistence guards.
     */
    public void validateStatusTransition(NodeStatus from, NodeStatus to) {
        Objects.requireNonNull(from, "from must not be null");
        Objects.requireNonNull(to, "to must not be null");
        boolean allowed = switch (from) {
            case PENDING -> to == NodeStatus.QUEUED || to == NodeStatus.CANCELLED;
            case QUEUED -> to == NodeStatus.RUNNING || to == NodeStatus.RETRYING || to == NodeStatus.CANCELLED;
            case RUNNING -> to == NodeStatus.SUCCEEDED
                    || to == NodeStatus.FAILED
                    || to == NodeStatus.RETRYING
                    || to == NodeStatus.CANCELLED;
            case RETRYING -> to == NodeStatus.QUEUED
                    || to == NodeStatus.RUNNING
                    || to == NodeStatus.FAILED
                    || to == NodeStatus.CANCELLED;
            case SUCCEEDED, FAILED, CANCELLED -> false;
        };
        if (!allowed) {
            throw new IllegalStateTransitionException(
                    "DagNode",
                    from.name(),
                    to.name(),
                    "Transition " + from + " -> " + to + " is prohibited by NodeStateMachine");
        }
    }

    private static IllegalStateTransitionException reject(NodeState current, NodeEvent event, String reason) {
        return new IllegalStateTransitionException(
                "DagNode",
                current.status().name(),
                event.getClass().getSimpleName(),
                reason);
    }
}
