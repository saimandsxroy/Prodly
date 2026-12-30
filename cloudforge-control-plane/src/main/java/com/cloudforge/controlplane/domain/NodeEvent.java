package com.cloudforge.controlplane.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Closed algebraic sum type of events accepted by {@link NodeStateMachine}.
 */
public sealed interface NodeEvent permits
        NodeEvent.Enqueue,
        NodeEvent.Dispatch,
        NodeEvent.CompleteSucceeded,
        NodeEvent.ScheduleRetry,
        NodeEvent.CompleteFailed,
        NodeEvent.Cancel {

    Instant occurredAt();

    record Enqueue(Instant occurredAt) implements NodeEvent {
        public Enqueue {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record Dispatch(String workerId, long fencingToken, Instant occurredAt) implements NodeEvent {
        public Dispatch {
            if (workerId == null || workerId.isBlank()) {
                throw new IllegalArgumentException("workerId must not be null or blank");
            }
            if (fencingToken <= 0) {
                throw new IllegalArgumentException("fencingToken must be positive");
            }
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record CompleteSucceeded(long fencingToken, Instant occurredAt) implements NodeEvent {
        public CompleteSucceeded {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record ScheduleRetry(long fencingToken, String reason, Instant nextRetryAt, Instant occurredAt) implements NodeEvent {
        public ScheduleRetry {
            Objects.requireNonNull(nextRetryAt, "nextRetryAt must not be null");
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record CompleteFailed(long fencingToken, String reason, Instant occurredAt) implements NodeEvent {
        public CompleteFailed {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record Cancel(String reason, Instant occurredAt) implements NodeEvent {
        public Cancel {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }
}
