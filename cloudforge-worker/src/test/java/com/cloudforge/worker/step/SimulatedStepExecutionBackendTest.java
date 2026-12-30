package com.cloudforge.worker.step;

import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SimulatedStepExecutionBackendTest {

    @Test
    void executesSuccessAndInjectsFailuresDeterministically() {
        TaskAssignment assignment = TaskAssignment.newBuilder()
                .setFencingToken(3L)
                .setTraceId("trace-1")
                .setDeploymentId("dep-1")
                .setDagRunId("run-1")
                .setNodeId("node-hc")
                .setNodeKey("HEALTH_CHECK")
                .setStepType(StepType.STEP_TYPE_PROBE)
                .setAttempt(1)
                .putStepParams("projectName", "spring-demo-healthy")
                .build();

        StepExecutor step = StepExecutor.fromAssignment(assignment);
        SimulatedStepExecutionBackend healthyBackend = new SimulatedStepExecutionBackend(10L, "", "", 0L, "");
        List<String> logs = new ArrayList<>();
        StepExecutionBackend.ExecutionOutcome ok = healthyBackend.execute(
                new StepExecutionBackend.ExecutionRequest(step, "run-1", "HEALTH_CHECK", 1, Map.of("projectName", "spring-demo-healthy")),
                (stream, line) -> logs.add(line));

        assertTrue(ok.succeeded());
        assertEquals(0, ok.exitCode());
        assertFalse(logs.isEmpty());

        SimulatedStepExecutionBackend failOnceBackend = new SimulatedStepExecutionBackend(5L, "", "HEALTH_CHECK", 0L, "");
        StepExecutionBackend.ExecutionOutcome fail1 = failOnceBackend.execute(
                new StepExecutionBackend.ExecutionRequest(step, "run-1", "HEALTH_CHECK", 1, Map.of()),
                (stream, line) -> {});
        assertFalse(fail1.succeeded());

        StepExecutionBackend.ExecutionOutcome pass2 = failOnceBackend.execute(
                new StepExecutionBackend.ExecutionRequest(step, "run-1", "HEALTH_CHECK", 2, Map.of()),
                (stream, line) -> {});
        assertTrue(pass2.succeeded());
    }
}
