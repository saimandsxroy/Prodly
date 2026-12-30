package com.cloudforge.controlplane.auth;

import com.cloudforge.controlplane.AbstractIntegrationTest;
import com.cloudforge.controlplane.domain.UserEntity;
import com.cloudforge.controlplane.repository.UserRepository;
import com.cloudforge.controlplane.security.ConfigEncryptionService;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class GitHubOAuthIntegrationTest extends AbstractIntegrationTest {

    private static HttpServer mockGitHubServer;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private ConfigEncryptionService encryptionService;

    @DynamicPropertySource
    static void registerOAuthServer(DynamicPropertyRegistry registry) throws IOException {
        mockGitHubServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockGitHubServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        mockGitHubServer.createContext("/login/oauth/access_token", exchange -> {
            byte[] body = "{\"access_token\":\"mock-oauth-access-token-test\",\"token_type\":\"bearer\"}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });

        mockGitHubServer.createContext("/user", exchange -> {
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (!"Bearer mock-oauth-access-token-test".equals(auth)) {
                exchange.sendResponseHeaders(401, -1);
                return;
            }
            byte[] body = """
                    {
                      "id": 158268906,
                      "login": "saimandsxroy",
                      "name": "Saimands Roy",
                      "email": "saimands@cloudforge.dev",
                      "avatar_url": "https://avatars.githubusercontent.com/u/158268906"
                    }
                    """.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });

        mockGitHubServer.start();
        String baseUrl = "http://127.0.0.1:" + mockGitHubServer.getAddress().getPort();
        registry.add("cloudforge.auth.github.client-id", () -> "test-client-id");
        registry.add("cloudforge.auth.github.client-secret", () -> "test-client-secret");
        registry.add("cloudforge.auth.github.token-url", () -> baseUrl + "/login/oauth/access_token");
        registry.add("cloudforge.auth.github.user-api-url", () -> baseUrl + "/user");
        registry.add("cloudforge.auth.enforce", () -> "true");
    }

    @AfterAll
    static void stopMockGitHubServer() {
        if (mockGitHubServer != null) {
            mockGitHubServer.stop(0);
        }
    }

    @Test
    void enforcesAuthCompletesOAuthFlowEncryptsGitHubTokenAndRejectsStateReplay() {
        // 1. Unauthenticated protected call is rejected when auth.enforce=true
        ResponseEntity<Map> unauthResp = restTemplate.getForEntity("/api/v1/projects", Map.class);
        assertEquals(HttpStatus.UNAUTHORIZED, unauthResp.getStatusCode());

        // 2. /api/v1/health remains accessible for readiness probes
        ResponseEntity<Map> healthResp = restTemplate.getForEntity("/api/v1/health", Map.class);
        assertEquals(HttpStatus.OK, healthResp.getStatusCode());

        // 3. Initiate GitHub OAuth login -> generates authorizeUrl + Redis-backed CSRF state
        ResponseEntity<GitHubOAuthService.AuthorizationRequest> loginInit = restTemplate.getForEntity(
                "/api/v1/auth/github/login",
                GitHubOAuthService.AuthorizationRequest.class);
        assertEquals(HttpStatus.OK, loginInit.getStatusCode());
        assertNotNull(loginInit.getBody());
        String state = loginInit.getBody().state();
        assertTrue(loginInit.getBody().authorizeUrl().contains("state=" + state));

        // 4. Complete callback -> issues HS256 JWT and persists AES-256-GCM encrypted GitHub token
        ResponseEntity<GitHubOAuthService.OAuthLoginResult> callbackResp = restTemplate.getForEntity(
                "/api/v1/auth/github/callback?code=sample-code&state=" + state,
                GitHubOAuthService.OAuthLoginResult.class);
        assertEquals(HttpStatus.OK, callbackResp.getStatusCode());
        assertNotNull(callbackResp.getBody());
        String jwt = callbackResp.getBody().token();
        assertEquals("saimandsxroy", callbackResp.getBody().user().login());

        UserEntity persisted = userRepository.findByGithubId(158268906L).orElseThrow();
        assertTrue(persisted.getAccessTokenEncrypted().startsWith("enc:v1:"));
        assertFalse(persisted.getAccessTokenEncrypted().contains("mock-oauth-access-token-test"));
        assertEquals("mock-oauth-access-token-test", encryptionService.decrypt(persisted.getAccessTokenEncrypted()));

        // 5. Replaying the same OAuth state fails with 401
        ResponseEntity<Map> replayResp = restTemplate.getForEntity(
                "/api/v1/auth/github/callback?code=sample-code&state=" + state,
                Map.class);
        assertEquals(HttpStatus.UNAUTHORIZED, replayResp.getStatusCode());

        // 6. Authenticated /api/v1/auth/me and protected /api/v1/projects succeed with Bearer JWT
        HttpHeaders authHeaders = new HttpHeaders();
        authHeaders.setBearerAuth(jwt);

        ResponseEntity<GitHubOAuthService.UserProfileView> meResp = restTemplate.exchange(
                "/api/v1/auth/me",
                HttpMethod.GET,
                new HttpEntity<>(authHeaders),
                GitHubOAuthService.UserProfileView.class);
        assertEquals(HttpStatus.OK, meResp.getStatusCode());
        assertEquals("saimandsxroy", meResp.getBody().login());

        ResponseEntity<Object[]> projectsResp = restTemplate.exchange(
                "/api/v1/projects",
                HttpMethod.GET,
                new HttpEntity<>(authHeaders),
                Object[].class);
        assertEquals(HttpStatus.OK, projectsResp.getStatusCode());
    }
}
