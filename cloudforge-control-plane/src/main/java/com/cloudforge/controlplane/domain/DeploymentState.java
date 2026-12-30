package com.cloudforge.controlplane.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Closed algebraic sum type representing every valid state in the CloudForge deployment FSM.
 */
public sealed interface DeploymentState permits
        DeploymentState.Pending,
        DeploymentState.Queued,
        DeploymentState.Building,
        DeploymentState.Deploying,
        DeploymentState.Probing,
        DeploymentState.Running,
        DeploymentState.Retrying,
        DeploymentState.Live,
        DeploymentState.Succeeded,
        DeploymentState.Failed,
        DeploymentState.RollingBack,
        DeploymentState.RolledBack,
        DeploymentState.Cancelled {

    DeploymentStatus status();

    default boolean isTerminal() {
        return status().isTerminal();
    }

    record Pending(Instant createdAt) implements DeploymentState {
        public Pending {
            Objects.requireNonNull(createdAt, "createdAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.PENDING;
        }
    }

    record Queued(Instant queuedAt) implements DeploymentState {
        public Queued {
            Objects.requireNonNull(queuedAt, "queuedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.QUEUED;
        }
    }

    record Building(String workerId, long fencingToken, Instant startedAt) implements DeploymentState {
        public Building {
            if (workerId == null || workerId.isBlank()) {
                throw new IllegalArgumentException("workerId must not be null or blank");
            }
            if (fencingToken < 0) {
                throw new IllegalArgumentException("fencingToken must be >= 0");
            }
            Objects.requireNonNull(startedAt, "startedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.BUILDING;
        }
    }

    record Deploying(String imageTag, long fencingToken, Instant startedAt) implements DeploymentState {
        public Deploying {
            if (imageTag == null || imageTag.isBlank()) {
                throw new IllegalArgumentException("imageTag must not be null or blank");
            }
            if (fencingToken < 0) {
                throw new IllegalArgumentException("fencingToken must be >= 0");
            }
            Objects.requireNonNull(startedAt, "startedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.DEPLOYING;
        }
    }

    record Probing(String candidateUrl, long fencingToken, Instant startedAt) implements DeploymentState {
        public Probing {
            if (candidateUrl == null || candidateUrl.isBlank()) {
                throw new IllegalArgumentException("candidateUrl must not be null or blank");
            }
            if (fencingToken < 0) {
                throw new IllegalArgumentException("fencingToken must be >= 0");
            }
            Objects.requireNonNull(startedAt, "startedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.PROBING;
        }
    }

    record Running(UUID dagRunId, Instant startedAt) implements DeploymentState {
        public Running {
            Objects.requireNonNull(dagRunId, "dagRunId must not be null");
            Objects.requireNonNull(startedAt, "startedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.RUNNING;
        }
    }

    record Retrying(UUID dagRunId, String reason, Instant retryScheduledAt) implements DeploymentState {
        public Retrying {
            Objects.requireNonNull(dagRunId, "dagRunId must not be null");
            Objects.requireNonNull(retryScheduledAt, "retryScheduledAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.RETRYING;
        }
    }

    record Live(String activeUrl, Instant promotedAt) implements DeploymentState {
        public Live {
            if (activeUrl == null || activeUrl.isBlank()) {
                throw new IllegalArgumentException("activeUrl must not be null or blank");
            }
            Objects.requireNonNull(promotedAt, "promotedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.LIVE;
        }
    }

    record Succeeded(String activeUrl, Instant finishedAt) implements DeploymentState {
        public Succeeded {
            Objects.requireNonNull(finishedAt, "finishedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.SUCCEEDED;
        }
    }

    record Failed(String failedNodeId, String reason, Instant failedAt) implements DeploymentState {
        public Failed {
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("reason must not be null or blank");
            }
            Objects.requireNonNull(failedAt, "failedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.FAILED;
        }
    }

    record RollingBack(UUID targetDeploymentId, String reason, Instant startedAt) implements DeploymentState {
        public RollingBack {
            Objects.requireNonNull(targetDeploymentId, "targetDeploymentId must not be null");
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("reason must not be null or blank");
            }
            Objects.requireNonNull(startedAt, "startedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.ROLLING_BACK;
        }
    }

    record RolledBack(UUID targetDeploymentId, Instant completedAt) implements DeploymentState {
        public RolledBack {
            Objects.requireNonNull(targetDeploymentId, "targetDeploymentId must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.ROLLED_BACK;
        }
    }

    record Cancelled(String reason, Instant cancelledAt) implements DeploymentState {
        public Cancelled {
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("reason must not be null or blank");
            }
            Objects.requireNonNull(cancelledAt, "cancelledAt must not be null");
        }

        @Override
        public DeploymentStatus status() {
            return DeploymentStatus.CANCELLED;
        }
    }
}
