package com.cloudforge.controlplane.domain;

import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Pure deterministic finite-state machine validator for deployment lifecycle transitions.
 */
@Component
public class DeploymentStateMachine {

    public DeploymentTransitionResult transition(DeploymentState current, DeploymentEvent event) {
        Objects.requireNonNull(current, "current state must not be null");
        Objects.requireNonNull(event, "event must not be null");

        return switch (current) {
            case DeploymentState.Pending ignored -> switch (event) {
                case DeploymentEvent.QueueRun e -> allowed(
                        new DeploymentState.Queued(e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                default -> rejected(current, event, "PENDING can only transition via QueueRun or CancelRequested");
            };

            case DeploymentState.Queued ignored -> switch (event) {
                case DeploymentEvent.StartRun e -> allowed(
                        new DeploymentState.Running(e.dagRunId(), e.occurredAt()));
                case DeploymentEvent.StartBuild e -> allowed(
                        new DeploymentState.Building(e.workerId(), e.fencingToken(), e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                case DeploymentEvent.StepFailed e -> allowed(
                        new DeploymentState.Failed(e.failedNodeId(), e.reason(), e.occurredAt()));
                default -> rejected(current, event, "QUEUED can only transition via StartRun, StartBuild, CancelRequested, or StepFailed");
            };

            case DeploymentState.Running r -> switch (event) {
                case DeploymentEvent.RunSucceeded e -> allowed(
                        new DeploymentState.Succeeded(e.activeUrl(), e.occurredAt()));
                case DeploymentEvent.RunRetrying e -> allowed(
                        new DeploymentState.Retrying(r.dagRunId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.StepFailed e -> allowed(
                        new DeploymentState.Failed(e.failedNodeId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                default -> rejected(current, event, "Invalid event in RUNNING state");
            };

            case DeploymentState.Retrying ignored -> switch (event) {
                case DeploymentEvent.StartRun e -> allowed(
                        new DeploymentState.Running(e.dagRunId(), e.occurredAt()));
                case DeploymentEvent.RunSucceeded e -> allowed(
                        new DeploymentState.Succeeded(e.activeUrl(), e.occurredAt()));
                case DeploymentEvent.StepFailed e -> allowed(
                        new DeploymentState.Failed(e.failedNodeId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                default -> rejected(current, event, "Invalid event in RETRYING state");
            };

            case DeploymentState.Building b -> switch (event) {
                case DeploymentEvent.BuildSucceeded e when e.fencingToken() >= b.fencingToken() -> allowed(
                        new DeploymentState.Deploying(e.imageTag(), e.fencingToken(), e.occurredAt()));
                case DeploymentEvent.BuildSucceeded e -> rejected(
                        current, event, "Stale fencing token " + e.fencingToken() + " < active " + b.fencingToken());
                case DeploymentEvent.StepFailed e -> allowed(
                        new DeploymentState.Failed(e.failedNodeId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                default -> rejected(current, event, "Invalid event in BUILDING state");
            };

            case DeploymentState.Deploying d -> switch (event) {
                case DeploymentEvent.DeploySucceeded e when e.fencingToken() >= d.fencingToken() -> allowed(
                        new DeploymentState.Probing(e.candidateUrl(), e.fencingToken(), e.occurredAt()));
                case DeploymentEvent.DeploySucceeded e -> rejected(
                        current, event, "Stale fencing token " + e.fencingToken() + " < active " + d.fencingToken());
                case DeploymentEvent.StepFailed e -> allowed(
                        new DeploymentState.Failed(e.failedNodeId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                case DeploymentEvent.InitiateRollback e -> allowed(
                        new DeploymentState.RollingBack(e.targetDeploymentId(), e.reason(), e.occurredAt()));
                default -> rejected(current, event, "Invalid event in DEPLOYING state");
            };

            case DeploymentState.Probing ignored -> switch (event) {
                case DeploymentEvent.ProbeSucceeded e -> allowed(
                        new DeploymentState.Live(e.activeUrl(), e.occurredAt()));
                case DeploymentEvent.StepFailed e -> allowed(
                        new DeploymentState.Failed(e.failedNodeId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.InitiateRollback e -> allowed(
                        new DeploymentState.RollingBack(e.targetDeploymentId(), e.reason(), e.occurredAt()));
                case DeploymentEvent.CancelRequested e -> allowed(
                        new DeploymentState.Cancelled(e.reason(), e.occurredAt()));
                default -> rejected(current, event, "Invalid event in PROBING state");
            };

            case DeploymentState.Live ignored -> switch (event) {
                case DeploymentEvent.InitiateRollback e -> allowed(
                        new DeploymentState.RollingBack(e.targetDeploymentId(), e.reason(), e.occurredAt()));
                default -> rejected(current, event, "LIVE deployments only accept InitiateRollback");
            };

            case DeploymentState.Succeeded ignored -> switch (event) {
                case DeploymentEvent.InitiateRollback e -> allowed(
                        new DeploymentState.RollingBack(e.targetDeploymentId(), e.reason(), e.occurredAt()));
                default -> rejected(current, event, "SUCCEEDED deployments only accept InitiateRollback");
            };

            case DeploymentState.Failed ignored -> switch (event) {
                case DeploymentEvent.InitiateRollback e -> allowed(
                        new DeploymentState.RollingBack(e.targetDeploymentId(), e.reason(), e.occurredAt()));
                default -> rejected(current, event, "FAILED deployments only accept InitiateRollback");
            };

            case DeploymentState.RollingBack r -> switch (event) {
                case DeploymentEvent.RollbackCompleted e when e.targetDeploymentId().equals(r.targetDeploymentId()) ->
                        allowed(new DeploymentState.RolledBack(e.targetDeploymentId(), e.occurredAt()));
                case DeploymentEvent.RollbackCompleted ignored -> rejected(
                        current, event, "RollbackCompleted targetDeploymentId mismatch");
                case DeploymentEvent.RollbackFailed e -> allowed(
                        new DeploymentState.Failed("rollback", e.reason(), e.occurredAt()));
                default -> rejected(current, event, "ROLLING_BACK only accepts RollbackCompleted or RollbackFailed");
            };

            case DeploymentState.RolledBack ignored -> rejected(
                    current, event, "ROLLED_BACK is a terminal state");

            case DeploymentState.Cancelled ignored -> rejected(
                    current, event, "CANCELLED is a terminal state");
        };
    }

    public DeploymentState requireTransition(DeploymentState current, DeploymentEvent event) {
        return switch (transition(current, event)) {
            case DeploymentTransitionResult.Allowed allowed -> allowed.nextState();
            case DeploymentTransitionResult.Rejected rejected -> throw new IllegalStateTransitionException(
                    "Deployment",
                    rejected.currentState().status().name(),
                    rejected.event().getClass().getSimpleName(),
                    rejected.reason());
        };
    }

    public void validateStatusTransition(DeploymentStatus from, DeploymentStatus to) {
        Objects.requireNonNull(from, "from must not be null");
        Objects.requireNonNull(to, "to must not be null");
        boolean allowed = switch (from) {
            case PENDING -> to == DeploymentStatus.QUEUED || to == DeploymentStatus.CANCELLED;
            case QUEUED -> to == DeploymentStatus.RUNNING
                    || to == DeploymentStatus.BUILDING
                    || to == DeploymentStatus.FAILED
                    || to == DeploymentStatus.CANCELLED;
            case RUNNING -> to == DeploymentStatus.SUCCEEDED
                    || to == DeploymentStatus.RETRYING
                    || to == DeploymentStatus.ROLLING_BACK
                    || to == DeploymentStatus.FAILED
                    || to == DeploymentStatus.CANCELLED;
            case RETRYING -> to == DeploymentStatus.RUNNING
                    || to == DeploymentStatus.SUCCEEDED
                    || to == DeploymentStatus.FAILED
                    || to == DeploymentStatus.CANCELLED;
            case BUILDING -> to == DeploymentStatus.DEPLOYING
                    || to == DeploymentStatus.FAILED
                    || to == DeploymentStatus.CANCELLED;
            case DEPLOYING -> to == DeploymentStatus.PROBING
                    || to == DeploymentStatus.FAILED
                    || to == DeploymentStatus.ROLLING_BACK
                    || to == DeploymentStatus.CANCELLED;
            case PROBING -> to == DeploymentStatus.LIVE
                    || to == DeploymentStatus.FAILED
                    || to == DeploymentStatus.ROLLING_BACK
                    || to == DeploymentStatus.CANCELLED;
            case LIVE, SUCCEEDED, FAILED -> to == DeploymentStatus.ROLLING_BACK;
            case ROLLING_BACK -> to == DeploymentStatus.ROLLED_BACK || to == DeploymentStatus.FAILED;
            case ROLLED_BACK, CANCELLED -> false;
        };
        if (!allowed) {
            throw new IllegalStateTransitionException(
                    "Deployment",
                    from.name(),
                    to.name(),
                    "Transition " + from + " -> " + to + " is prohibited by DeploymentStateMachine");
        }
    }

    private static DeploymentTransitionResult allowed(DeploymentState next) {
        return new DeploymentTransitionResult.Allowed(next);
    }

    private static DeploymentTransitionResult rejected(
            DeploymentState current,
            DeploymentEvent event,
            String reason) {
        return new DeploymentTransitionResult.Rejected(current, event, reason);
    }
}
