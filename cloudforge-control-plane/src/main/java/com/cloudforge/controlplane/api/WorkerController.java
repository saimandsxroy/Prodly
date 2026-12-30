package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.orchestrator.WorkerRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/workers")
public class WorkerController {

    public record WorkersResponse(
            int totalWorkers,
            int ringSize,
            int pendingRetries,
            List<WorkerRegistry.WorkerSnapshot> workers
    ) {
    }

    private final WorkerRegistry workerRegistry;

    public WorkerController(WorkerRegistry workerRegistry) {
        this.workerRegistry = workerRegistry;
    }

    @GetMapping
    public WorkersResponse listWorkers() {
        List<WorkerRegistry.WorkerSnapshot> snapshots = workerRegistry.listWorkers();
        return new WorkersResponse(
                snapshots.size(),
                workerRegistry.getRingSize(),
                workerRegistry.getPendingRetryCount(),
                snapshots);
    }
}
