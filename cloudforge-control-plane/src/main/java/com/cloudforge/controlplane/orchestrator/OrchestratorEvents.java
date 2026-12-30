package com.cloudforge.controlplane.orchestrator;

import java.util.UUID;

/**
 * Internal Spring application events decoupling {@link WorkerRegistry} watchdogs and retry
 * heap wakeups from {@link DagOrchestratorService}.
 */
public final class OrchestratorEvents {

    private OrchestratorEvents() {
    }

    public record NodeRetryReadyEvent(UUID nodeId) {
    }

    public record WorkerAvailableEvent(String workerId) {
    }
}
