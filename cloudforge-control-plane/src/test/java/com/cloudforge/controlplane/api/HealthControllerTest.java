package com.cloudforge.controlplane.api;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisClusterConnection;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisSentinelConnection;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HealthControllerTest {

    @Test
    void returnsOkWhenPostgresAndRedisAreHealthy() {
        HealthController controller = new HealthController(
                stubDataSource(true),
                stubRedisFactory(true));

        ResponseEntity<HealthController.HealthResponse> response = controller.checkHealth();
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals("UP", response.getBody().status());
        assertEquals("UP", response.getBody().checks().get("postgres").status());
        assertEquals("UP", response.getBody().checks().get("redis").status());
        assertTrue(response.getBody().virtualThreadsEnabled());
    }

    @Test
    void returnsServiceUnavailableWhenDependencyIsDown() {
        HealthController controller = new HealthController(
                stubDataSource(true),
                stubRedisFactory(false));

        ResponseEntity<HealthController.HealthResponse> response = controller.checkHealth();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.getStatusCode());
        assertNotNull(response.getBody());
        assertEquals("DEGRADED", response.getBody().status());
        assertEquals("UP", response.getBody().checks().get("postgres").status());
        assertEquals("DOWN", response.getBody().checks().get("redis").status());
    }

    private static DataSource stubDataSource(boolean healthy) {
        ResultSet resultSet = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> true;
                    case "close" -> null;
                    default -> null;
                });

        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> resultSet;
                    case "close" -> null;
                    default -> null;
                });

        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "prepareStatement" -> ps;
                    case "close" -> null;
                    default -> null;
                });

        return new DataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                if (!healthy) {
                    throw new SQLException("Connection refused");
                }
                return conn;
            }

            @Override
            public Connection getConnection(String username, String password) throws SQLException {
                return getConnection();
            }

            @Override public PrintWriter getLogWriter() { return null; }
            @Override public void setLogWriter(PrintWriter out) {}
            @Override public void setLoginTimeout(int seconds) {}
            @Override public int getLoginTimeout() { return 0; }
            @Override public Logger getParentLogger() { return Logger.getGlobal(); }
            @Override public <T> T unwrap(Class<T> iface) { return null; }
            @Override public boolean isWrapperFor(Class<?> iface) { return false; }
        };
    }

    private static RedisConnectionFactory stubRedisFactory(boolean healthy) {
        RedisConnection redisConnection = (RedisConnection) Proxy.newProxyInstance(
                RedisConnection.class.getClassLoader(),
                new Class<?>[]{RedisConnection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "ping" -> {
                        if (!healthy) {
                            throw new IllegalStateException("Redis unavailable");
                        }
                        yield "PONG";
                    }
                    case "close" -> null;
                    default -> null;
                });

        return new RedisConnectionFactory() {
            @Override
            public RedisConnection getConnection() throws DataAccessException {
                return redisConnection;
            }

            @Override public RedisClusterConnection getClusterConnection() { return null; }
            @Override public boolean getConvertPipelineAndTxResults() { return false; }
            @Override public RedisSentinelConnection getSentinelConnection() { return null; }
            @Override public DataAccessException translateExceptionIfPossible(RuntimeException ex) { return null; }
        };
    }
}
