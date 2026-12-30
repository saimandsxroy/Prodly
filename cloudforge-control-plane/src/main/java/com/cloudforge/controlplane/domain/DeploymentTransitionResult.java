package com.cloudforge.controlplane.domain;

/**
 * Result of validating a transition in {@link DeploymentStateMachine}.
 */
public sealed interface DeploymentTransitionResult permits
        DeploymentTransitionResult.Allowed,
        DeploymentTransitionResult.Rejected {

    boolean isAllowed();

    record Allowed(DeploymentState nextState) implements DeploymentTransitionResult {
        @Override
        public boolean isAllowed() {
            return true;
        }
    }

    record Rejected(DeploymentState currentState, DeploymentEvent event, String reason)
            implements DeploymentTransitionResult {
        @Override
        public boolean isAllowed() {
            return false;
        }
    }
}
