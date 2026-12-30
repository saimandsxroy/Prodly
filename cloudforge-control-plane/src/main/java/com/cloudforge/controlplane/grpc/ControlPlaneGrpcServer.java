package com.cloudforge.controlplane.grpc;

import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Lifecycle-managed Netty gRPC server running on Java 21 Virtual Threads.
 */
@Component
public class ControlPlaneGrpcServer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ControlPlaneGrpcServer.class);

    private final int configuredPort;
    private final WorkerOrchestratorGrpcService orchestratorGrpcService;
    private final TraceMdcServerInterceptor traceMdcInterceptor;

    private ExecutorService virtualThreadExecutor;
    private Server server;
    private volatile boolean running;

    public ControlPlaneGrpcServer(
            @Value("${cloudforge.grpc.port:9090}") int configuredPort,
            WorkerOrchestratorGrpcService orchestratorGrpcService,
            TraceMdcServerInterceptor traceMdcInterceptor) {
        this.configuredPort = configuredPort;
        this.orchestratorGrpcService = orchestratorGrpcService;
        this.traceMdcInterceptor = traceMdcInterceptor;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        try {
            this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
            this.server = Grpc.newServerBuilderForPort(configuredPort, InsecureServerCredentials.create())
                    .executor(virtualThreadExecutor)
                    .addService(ServerInterceptors.intercept(orchestratorGrpcService, traceMdcInterceptor))
                    .build()
                    .start();
            this.running = true;
            log.info("Control Plane gRPC server started on port {}", server.getPort());
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to start Control Plane gRPC server on port " + configuredPort, ex);
        }
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        if (server != null) {
            server.shutdown();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException ex) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        if (virtualThreadExecutor != null) {
            virtualThreadExecutor.shutdownNow();
        }
        log.info("Control Plane gRPC server stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 200;
    }

    public int getBoundPort() {
        return server != null ? server.getPort() : configuredPort;
    }
}
