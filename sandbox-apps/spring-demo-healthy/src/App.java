import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;

public final class App {

    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(envOrDefault("PORT", envOrDefault("APP_PORT", "8080")));
        String version = envOrDefault("APP_VERSION", "v1");
        String commitSha = envOrDefault("COMMIT_SHA", "local");

        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/", exchange -> {
            if (!"/".equals(exchange.getRequestURI().getPath())) {
                writeJson(exchange, 404, "{\"error\":\"not_found\"}");
                return;
            }
            String body = String.format(
                    "{\"app\":\"spring-demo-healthy\",\"status\":\"live\",\"version\":\"%s\",\"commit\":\"%s\"}",
                    escapeJson(version),
                    escapeJson(commitSha));
            writeJson(exchange, 200, body);
        });

        server.createContext("/health", exchange ->
                writeJson(exchange, 200, "{\"status\":\"UP\"}"));

        server.start();
        System.out.println("spring-demo-healthy listening on port " + port + " version=" + version + " commit=" + commitSha);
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
