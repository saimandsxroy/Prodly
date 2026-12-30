package com.cloudforge.controlplane.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Closed algebraic sum type representing every valid state in the DAG node execution FSM.
 */
public sealed interface NodeState permits
        NodeState.Pending,
        NodeState.Queued,
        NodeState.Running,
        NodeState.Retrying,
        NodeState.Succeeded,
        NodeState.Failed,
        NodeState.Cancelled {

    NodeStatus status();

    default boolean isTerminal() {
        return status().isTerminal();
    }

    record Pending() implements NodeState {
        @Override
        public NodeStatus status() {
            return NodeStatus.PENDING;
        }
    }

    record Queued(Instant queuedAt) implements NodeState {
        public Queued {
            Objects.requireNonNull(queuedAt, "queuedAt must not be null");
        }

        @Override
        public NodeStatus status() {
            return NodeStatus.QUEUED;
        }
    }

    record Running(String workerId, long fencingToken, Instant startedAt) implements NodeState {
        public Running {
            if (workerId == null || workerId.isBlank()) {
                throw new IllegalArgumentException("workerId must not be null or blank");
            }
            if (fencingToken <= 0) {
                throw new IllegalArgumentException("fencingToken must be positive");
            }
            Objects.requireNonNull(startedAt, "startedAt must not be null");
        }

        @Override
        public NodeStatus status() {
            return NodeStatus.RUNNING;
        }
    }

    record Retrying(long lastFencingToken, String reason, Instant nextRetryAt) implements NodeState {
        public Retrying {
            if (lastFencingToken < 0) {
                throw new IllegalArgumentException("lastFencingToken must be >= 0");
            }
            Objects.requireNonNull(nextRetryAt, "nextRetryAt must not be null");
        }

        @Override
        public NodeStatus status() {
            return NodeStatus.RETRYING;
        }
    }

    record Succeeded(long fencingToken, Instant finishedAt) implements NodeState {
        public Succeeded {
            if (fencingToken <= 0) {
                throw new IllegalArgumentException("fencingToken must be positive");
            }
            Objects.requireNonNull(finishedAt, "finishedAt must not be null");
        }

        @Override
        public NodeStatus status() {
            return NodeStatus.SUCCEEDED;
        }
    }

    record Failed(long fencingToken, String reason, Instant finishedAt) implements NodeState {
        public Failed {
            Objects.requireNonNull(finishedAt, "finishedAt must not be null");
        }

        @Override
        public NodeStatus status() {
            return NodeStatus.FAILED;
        }
    }

    record Cancelled(String reason, Instant cancelledAt) implements NodeState {
        public Cancelled {
            Objects.requireNonNull(cancelledAt, "cancelledAt must not be null");
        }

        @Override
        public NodeStatus status() {
            return NodeStatus.CANCELLED;
        }
    }
}
