package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.domain.ResourceNotFoundException;
import com.cloudforge.controlplane.orchestrator.WorkerRegistry;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/chaos")
public class ChaosController {

    public record ChaosKillResponse(
            String workerId,
            boolean killed,
            List<UUID> failedOverNodeIds
    ) {
    }

    private final WorkerRegistry workerRegistry;

    public ChaosController(WorkerRegistry workerRegistry) {
        this.workerRegistry = workerRegistry;
    }

    @PostMapping("/workers/{workerId}/kill")
    public ResponseEntity<ChaosKillResponse> killWorker(@PathVariable("workerId") String workerId) {
        WorkerRegistry.KillWorkerResult result = workerRegistry.killWorker(workerId);
        if (!result.found()) {
            throw new ResourceNotFoundException("Worker not connected: " + workerId);
        }
        return ResponseEntity.ok(new ChaosKillResponse(
                result.workerId(),
                true,
                result.failedOverNodeIds()));
    }
}
