package com.cloudforge.controlplane.domain;

/**
 * Typed domain exception thrown when a deployment or DAG node attempts an illegal FSM transition.
 */
public class IllegalStateTransitionException extends IllegalStateException {

    private final String entityType;
    private final String currentState;
    private final String attemptedTransition;

    public IllegalStateTransitionException(String entityType, String currentState, String attemptedTransition, String reason) {
        super("Illegal " + entityType + " transition from " + currentState
                + " on " + attemptedTransition + ": " + reason);
        this.entityType = entityType;
        this.currentState = currentState;
        this.attemptedTransition = attemptedTransition;
    }

    public String getEntityType() {
        return entityType;
    }

    public String getCurrentState() {
        return currentState;
    }

    public String getAttemptedTransition() {
        return attemptedTransition;
    }
}
