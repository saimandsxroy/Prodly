package com.cloudforge.controlplane.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Closed algebraic sum type of events accepted by {@link DeploymentStateMachine}.
 */
public sealed interface DeploymentEvent permits
        DeploymentEvent.QueueRun,
        DeploymentEvent.StartRun,
        DeploymentEvent.StartBuild,
        DeploymentEvent.BuildSucceeded,
        DeploymentEvent.DeploySucceeded,
        DeploymentEvent.ProbeSucceeded,
        DeploymentEvent.RunSucceeded,
        DeploymentEvent.RunRetrying,
        DeploymentEvent.StepFailed,
        DeploymentEvent.CancelRequested,
        DeploymentEvent.InitiateRollback,
        DeploymentEvent.RollbackCompleted,
        DeploymentEvent.RollbackFailed {

    Instant occurredAt();

    record QueueRun(Instant occurredAt) implements DeploymentEvent {
        public QueueRun {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record StartRun(UUID dagRunId, Instant occurredAt) implements DeploymentEvent {
        public StartRun {
            Objects.requireNonNull(dagRunId, "dagRunId must not be null");
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record StartBuild(String workerId, long fencingToken, Instant occurredAt) implements DeploymentEvent {
        public StartBuild {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record BuildSucceeded(String imageTag, long fencingToken, Instant occurredAt) implements DeploymentEvent {
        public BuildSucceeded {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record DeploySucceeded(String candidateUrl, long fencingToken, Instant occurredAt) implements DeploymentEvent {
        public DeploySucceeded {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record ProbeSucceeded(String activeUrl, Instant occurredAt) implements DeploymentEvent {
        public ProbeSucceeded {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record RunSucceeded(String activeUrl, Instant occurredAt) implements DeploymentEvent {
        public RunSucceeded {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record RunRetrying(UUID dagRunId, String reason, Instant occurredAt) implements DeploymentEvent {
        public RunRetrying {
            Objects.requireNonNull(dagRunId, "dagRunId must not be null");
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record StepFailed(String failedNodeId, String reason, Instant occurredAt) implements DeploymentEvent {
        public StepFailed {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record CancelRequested(String reason, Instant occurredAt) implements DeploymentEvent {
        public CancelRequested {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record InitiateRollback(UUID targetDeploymentId, String reason, Instant occurredAt) implements DeploymentEvent {
        public InitiateRollback {
            Objects.requireNonNull(targetDeploymentId, "targetDeploymentId must not be null");
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record RollbackCompleted(UUID targetDeploymentId, Instant occurredAt) implements DeploymentEvent {
        public RollbackCompleted {
            Objects.requireNonNull(targetDeploymentId, "targetDeploymentId must not be null");
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }

    record RollbackFailed(String reason, Instant occurredAt) implements DeploymentEvent {
        public RollbackFailed {
            Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        }
    }
}
