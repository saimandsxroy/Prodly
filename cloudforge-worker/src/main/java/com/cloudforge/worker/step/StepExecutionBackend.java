package com.cloudforge.worker.step;

import com.cloudforge.proto.orchestrator.v1.LogStream;

import java.util.Map;

/**
 * Pluggable step execution backend abstraction cleanly separating Phase 2 simulated/local
 * execution from Phase 3 BuildKit/Kubernetes execution.
 */
public interface StepExecutionBackend {

    @FunctionalInterface
    interface LogEmitter {
        void emit(LogStream stream, String line);
    }

    record ExecutionRequest(
            StepExecutor step,
            String dagRunId,
            String nodeKey,
            int attempt,
            Map<String, String> stepParams
    ) {
    }

    record ExecutionOutcome(
            boolean succeeded,
            int exitCode,
            String summary,
            String errorMessage,
            Map<String, String> outputs
    ) {
        public static ExecutionOutcome success(String summary, Map<String, String> outputs) {
            return new ExecutionOutcome(true, 0, summary, "", outputs == null ? Map.of() : Map.copyOf(outputs));
        }

        public static ExecutionOutcome failure(int exitCode, String errorMessage, Map<String, String> outputs) {
            return new ExecutionOutcome(false, exitCode, "", errorMessage, outputs == null ? Map.of() : Map.copyOf(outputs));
        }
    }

    ExecutionOutcome execute(ExecutionRequest request, LogEmitter logEmitter);
}
