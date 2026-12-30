package com.cloudforge.worker.step;

import com.cloudforge.proto.orchestrator.v1.StepType;
import com.cloudforge.proto.orchestrator.v1.TaskAssignment;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StepExecutorTest {

    @Test
    void decodesAllSealedStepTypesFromProtobufAssignment() {
        TaskAssignment build = TaskAssignment.newBuilder()
                .setFencingToken(7L)
                .setTraceId("trace-123")
                .setDeploymentId("dep-1")
                .setNodeId("node-build")
                .setStepType(StepType.STEP_TYPE_BUILD)
                .setRepoUrl("https://github.com/org/app.git")
                .setCommitSha("abc1234")
                .setImageTag("localhost:5050/app:abc1234")
                .putEnvConfig("JAVA_HOME", "/opt/java")
                .build();

        StepExecutor parsedBuild = StepExecutor.fromAssignment(build);
        StepExecutor.BuildStep buildStep = assertInstanceOf(StepExecutor.BuildStep.class, parsedBuild);
        assertEquals(7L, buildStep.fencingToken());
        assertEquals("abc1234", buildStep.commitSha());
        assertEquals("/opt/java", buildStep.envConfig().get("JAVA_HOME"));

        TaskAssignment deploy = build.toBuilder()
                .setNodeId("node-deploy")
                .setStepType(StepType.STEP_TYPE_DEPLOY)
                .putStepParams("namespace", "prod-apps")
                .putStepParams("port", "8080")
                .build();
        StepExecutor.DeployStep deployStep = assertInstanceOf(
                StepExecutor.DeployStep.class, StepExecutor.fromAssignment(deploy));
        assertEquals("prod-apps", deployStep.namespace());
        assertEquals(8080, deployStep.containerPort());

        TaskAssignment probe = build.toBuilder()
                .setNodeId("node-probe")
                .setStepType(StepType.STEP_TYPE_PROBE)
                .putStepParams("targetUrl", "http://localhost:30080")
                .putStepParams("healthCheckPath", "/actuator/health")
                .putStepParams("expectedStatus", "200")
                .build();
        StepExecutor.ProbeStep probeStep = assertInstanceOf(
                StepExecutor.ProbeStep.class, StepExecutor.fromAssignment(probe));
        assertEquals("/actuator/health", probeStep.healthCheckPath());

        TaskAssignment rollback = build.toBuilder()
                .setNodeId("node-rollback")
                .setStepType(StepType.STEP_TYPE_ROLLBACK)
                .putStepParams("targetDeploymentId", "dep-0")
                .build();
        StepExecutor.RollbackStep rollbackStep = assertInstanceOf(
                StepExecutor.RollbackStep.class, StepExecutor.fromAssignment(rollback));
        assertEquals("dep-0", rollbackStep.targetDeploymentId());
    }

    @Test
    void rejectsZeroFencingTokenAndUnspecifiedStepType() {
        TaskAssignment invalidToken = TaskAssignment.newBuilder()
                .setFencingToken(0L)
                .setTraceId("trace-1")
                .setDeploymentId("dep-1")
                .setNodeId("node-1")
                .setStepType(StepType.STEP_TYPE_BUILD)
                .build();
        assertThrows(IllegalArgumentException.class, () -> StepExecutor.fromAssignment(invalidToken));

        TaskAssignment unspecified = invalidToken.toBuilder()
                .setFencingToken(1L)
                .setStepType(StepType.STEP_TYPE_UNSPECIFIED)
                .build();
        assertThrows(IllegalArgumentException.class, () -> StepExecutor.fromAssignment(unspecified));
    }
}
