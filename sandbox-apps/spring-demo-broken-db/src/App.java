import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;

public final class App {

    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(envOrDefault("PORT", envOrDefault("APP_PORT", "8080")));
        String dbHost = envOrDefault("DB_HOST", "localhost");
        int dbPort = Integer.parseInt(envOrDefault("DB_PORT", "5432"));
        boolean skipDbCheck = Boolean.parseBoolean(envOrDefault("SKIP_DB_CHECK", "false"));

        if (!skipDbCheck) {
            checkDatabaseTcp(dbHost, dbPort);
        }

        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/", exchange -> {
            if (!"/".equals(exchange.getRequestURI().getPath())) {
                writeJson(exchange, 404, "{\"error\":\"not_found\"}");
                return;
            }
            if (!skipDbCheck) {
                try {
                    verifyDatabaseOrThrow(dbHost, dbPort);
                } catch (IOException ex) {
                    String err = String.format(
                            "{\"app\":\"spring-demo-broken-db\",\"status\":\"degraded\",\"error\":\"%s\"}",
                            escapeJson(ex.getMessage()));
                    writeJson(exchange, 503, err);
                    return;
                }
            }
            String body = String.format(
                    "{\"app\":\"spring-demo-broken-db\",\"status\":\"live\",\"dbHost\":\"%s\",\"dbPort\":%d}",
                    escapeJson(dbHost),
                    dbPort);
            writeJson(exchange, 200, body);
        });

        server.createContext("/health", exchange -> {
            if (skipDbCheck) {
                writeJson(exchange, 200, "{\"status\":\"UP\",\"dbCheck\":\"skipped\"}");
                return;
            }
            try {
                verifyDatabaseOrThrow(dbHost, dbPort);
                writeJson(exchange, 200, "{\"status\":\"UP\"}");
            } catch (IOException ex) {
                logPostgresFailure(dbHost, dbPort, ex);
                String body = String.format(
                        "{\"status\":\"DOWN\",\"error\":\"%s\"}",
                        escapeJson(ex.getMessage()));
                writeJson(exchange, 503, body);
            }
        });

        server.start();
        System.out.println("spring-demo-broken-db listening on port " + port
                + " dbHost=" + dbHost + " dbPort=" + dbPort + " skipDbCheck=" + skipDbCheck);
    }

    private static void checkDatabaseTcp(String dbHost, int dbPort) {
        try {
            verifyDatabaseOrThrow(dbHost, dbPort);
            System.out.println("Database TCP check succeeded for " + dbHost + ":" + dbPort);
        } catch (IOException ex) {
            logPostgresFailure(dbHost, dbPort, ex);
        }
    }

    private static void verifyDatabaseOrThrow(String dbHost, int dbPort) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(dbHost, dbPort), 1500);
        }
    }

    private static void logPostgresFailure(String dbHost, int dbPort, IOException cause) {
        System.err.println("org.postgresql.util.PSQLException: Connection to " + dbHost + ":" + dbPort
                + " refused. Check that the hostname and port are correct and that the postmaster is accepting TCP/IP connections.");
        System.err.println("Caused by: " + cause.getClass().getName() + ": " + cause.getMessage());
        System.err.println("\tat org.postgresql.core.v3.ConnectionFactoryImpl.openConnectionImpl(ConnectionFactoryImpl.java:342)");
        System.err.println("\tat com.zaxxer.hikari.pool.HikariPool.checkFailFast(HikariPool.java:550)");
    }

    private static void writeJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val != null && !val.isBlank()) ? val.trim() : fallback;
    }

    private static String escapeJson(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
