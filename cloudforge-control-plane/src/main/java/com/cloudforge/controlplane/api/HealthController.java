package com.cloudforge.controlplane.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/health")
public class HealthController {

    private static final Logger log = LoggerFactory.getLogger(HealthController.class);

    public record DependencyStatus(String status, long latencyMs, String detail) {
    }

    public record HealthResponse(
            String status,
            String service,
            Instant timestamp,
            String javaVersion,
            boolean virtualThreadsEnabled,
            Map<String, DependencyStatus> checks
    ) {
    }

    private final DataSource dataSource;
    private final RedisConnectionFactory redisConnectionFactory;

    public HealthController(DataSource dataSource, RedisConnectionFactory redisConnectionFactory) {
        this.dataSource = dataSource;
        this.redisConnectionFactory = redisConnectionFactory;
    }

    @GetMapping
    public ResponseEntity<HealthResponse> checkHealth() {
        DependencyStatus postgres = checkPostgres();
        DependencyStatus redis = checkRedis();

        boolean allHealthy = "UP".equals(postgres.status()) && "UP".equals(redis.status());
        String overallStatus = allHealthy ? "UP" : "DEGRADED";

        Map<String, DependencyStatus> checks = new LinkedHashMap<>();
        checks.put("postgres", postgres);
        checks.put("redis", redis);

        HealthResponse response = new HealthResponse(
                overallStatus,
                "cloudforge-control-plane",
                Instant.now(),
                System.getProperty("java.version"),
                true,
                checks);

        HttpStatus httpStatus = allHealthy ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE;
        return ResponseEntity.status(httpStatus).body(response);
    }

    private DependencyStatus checkPostgres() {
        long start = System.nanoTime();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT 1");
             ResultSet rs = statement.executeQuery()) {
            boolean hasRow = rs.next();
            long latencyMs = elapsedMs(start);
            return hasRow
                    ? new DependencyStatus("UP", latencyMs, "PostgreSQL reachable")
                    : new DependencyStatus("DOWN", latencyMs, "PostgreSQL probe returned no rows");
        } catch (Exception ex) {
            long latencyMs = elapsedMs(start);
            log.warn("PostgreSQL readiness probe failed: {}", ex.getMessage());
            return new DependencyStatus("DOWN", latencyMs, ex.getClass().getSimpleName());
        }
    }

    private DependencyStatus checkRedis() {
        long start = System.nanoTime();
        try (RedisConnection connection = redisConnectionFactory.getConnection()) {
            String pong = connection.ping();
            long latencyMs = elapsedMs(start);
            if ("PONG".equalsIgnoreCase(pong)) {
                return new DependencyStatus("UP", latencyMs, "Redis PONG");
            }
            return new DependencyStatus("DOWN", latencyMs, "Unexpected Redis PING response");
        } catch (Exception ex) {
            long latencyMs = elapsedMs(start);
            log.warn("Redis readiness probe failed: {}", ex.getMessage());
            return new DependencyStatus("DOWN", latencyMs, ex.getClass().getSimpleName());
        }
    }

    private static long elapsedMs(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
    }
}
