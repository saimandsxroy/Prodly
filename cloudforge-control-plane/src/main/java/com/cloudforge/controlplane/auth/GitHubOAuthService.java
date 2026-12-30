package com.cloudforge.controlplane.auth;

import com.cloudforge.controlplane.domain.UnauthorizedException;
import com.cloudforge.controlplane.domain.UserEntity;
import com.cloudforge.controlplane.repository.UserRepository;
import com.cloudforge.controlplane.security.ConfigEncryptionService;
import com.cloudforge.controlplane.security.JwtSessionService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Implements GitHub OAuth 2.0 Authorization Code flow with Redis-backed CSRF {@code state},
 * AES-256-GCM encrypted GitHub access token persistence, and HS256 JWT session issuance.
 */
@Service
public class GitHubOAuthService {

    private static final String STATE_KEY_PREFIX = "oauth:state:";
    private static final Duration STATE_TTL = Duration.ofMinutes(10);

    public record AuthorizationRequest(
            String authorizeUrl,
            String state
    ) {
    }

    public record UserProfileView(
            UUID id,
            long githubId,
            String login,
            String name,
            String email,
            String avatarUrl
    ) {
        public static UserProfileView from(UserEntity entity) {
            return new UserProfileView(
                    entity.getId(),
                    entity.getGithubId(),
                    entity.getLogin(),
                    entity.getName(),
                    entity.getEmail(),
                    entity.getAvatarUrl());
        }
    }

    public record OAuthLoginResult(
            String token,
            String tokenType,
            Instant expiresAt,
            UserProfileView user
    ) {
    }

    private final StringRedisTemplate redisTemplate;
    private final UserRepository userRepository;
    private final ConfigEncryptionService encryptionService;
    private final JwtSessionService jwtSessionService;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    private final String clientId;
    private final String clientSecret;
    private final String authorizeBaseUrl;
    private final String tokenUrl;
    private final String userApiUrl;
    private final String callbackUrl;

    public GitHubOAuthService(
            StringRedisTemplate redisTemplate,
            UserRepository userRepository,
            ConfigEncryptionService encryptionService,
            JwtSessionService jwtSessionService,
            ObjectMapper objectMapper,
            @Value("${cloudforge.auth.github.client-id:cloudforge-dev-client}") String clientId,
            @Value("${cloudforge.auth.github.client-secret:}") String clientSecret,
            @Value("${cloudforge.auth.github.authorize-url:https://github.com/login/oauth/authorize}") String authorizeBaseUrl,
            @Value("${cloudforge.auth.github.token-url:https://github.com/login/oauth/access_token}") String tokenUrl,
            @Value("${cloudforge.auth.github.user-api-url:https://api.github.com/user}") String userApiUrl,
            @Value("${cloudforge.auth.github.callback-url:http://localhost:8080/api/v1/auth/github/callback}") String callbackUrl) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate);
        this.userRepository = Objects.requireNonNull(userRepository);
        this.encryptionService = Objects.requireNonNull(encryptionService);
        this.jwtSessionService = Objects.requireNonNull(jwtSessionService);
        this.objectMapper = Objects.requireNonNull(objectMapper);
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        this.clientId = clientId;
        this.clientSecret = clientSecret;
        this.authorizeBaseUrl = authorizeBaseUrl;
        this.tokenUrl = tokenUrl;
        this.userApiUrl = userApiUrl;
        this.callbackUrl = callbackUrl;
    }

    public AuthorizationRequest initiateLogin(String customRedirectUri) {
        String state = UUID.randomUUID().toString();
        String effectiveRedirect = (customRedirectUri != null && !customRedirectUri.isBlank())
                ? customRedirectUri.trim()
                : callbackUrl;

        redisTemplate.opsForValue().set(STATE_KEY_PREFIX + state, effectiveRedirect, STATE_TTL);

        String authorizeUrl = authorizeBaseUrl
                + "?client_id=" + urlEncode(clientId)
                + "&redirect_uri=" + urlEncode(effectiveRedirect)
                + "&scope=" + urlEncode("read:user user:email repo")
                + "&state=" + urlEncode(state);

        return new AuthorizationRequest(authorizeUrl, state);
    }

    @Transactional
    public OAuthLoginResult exchangeCodeAndLogin(String code, String state) {
        if (code == null || code.isBlank()) {
            throw new UnauthorizedException("Missing OAuth authorization code");
        }
        if (state == null || state.isBlank()) {
            throw new UnauthorizedException("Missing OAuth state parameter");
        }

        String redirectUri = redisTemplate.opsForValue().getAndDelete(STATE_KEY_PREFIX + state.trim());
        if (redirectUri == null) {
            throw new UnauthorizedException("Invalid or expired OAuth state");
        }

        String githubAccessToken = exchangeCodeForAccessToken(code.trim(), redirectUri);
        JsonNode githubUser = fetchGitHubUserProfile(githubAccessToken);

        long githubId = githubUser.path("id").asLong(0L);
        String login = githubUser.path("login").asText("");
        if (githubId <= 0 || login.isBlank()) {
            throw new UnauthorizedException("GitHub user profile missing required id or login");
        }

        String name = nullableText(githubUser.get("name"));
        String email = nullableText(githubUser.get("email"));
        String avatarUrl = nullableText(githubUser.get("avatar_url"));
        String encryptedToken = encryptionService.encrypt(githubAccessToken);
        Instant now = Instant.now();

        UserEntity user = userRepository.findByGithubId(githubId)
                .map(existing -> {
                    existing.updateLoginProfile(login, name, email, avatarUrl, encryptedToken, now);
                    return existing;
                })
                .orElseGet(() -> new UserEntity(
                        UUID.randomUUID(),
                        githubId,
                        login,
                        name,
                        email,
                        avatarUrl,
                        encryptedToken,
                        now));

        UserEntity saved = userRepository.save(user);
        JwtSessionService.IssuedToken issued = jwtSessionService.issueToken(
                saved.getId(), saved.getGithubId(), saved.getLogin());

        return new OAuthLoginResult(
                issued.token(),
                "Bearer",
                issued.expiresAt(),
                UserProfileView.from(saved));
    }

    public UserProfileView getCurrentUserProfile(UUID userId) {
        return userRepository.findById(userId)
                .map(UserProfileView::from)
                .orElseThrow(() -> new UnauthorizedException("Authenticated user no longer exists"));
    }

    private String exchangeCodeForAccessToken(String code, String redirectUri) {
        try {
            String formBody = "client_id=" + urlEncode(clientId)
                    + "&client_secret=" + urlEncode(clientSecret)
                    + "&code=" + urlEncode(code)
                    + "&redirect_uri=" + urlEncode(redirectUri);

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(tokenUrl))
                    .timeout(Duration.ofSeconds(10))
                    .header("Accept", "application/json")
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(formBody))
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new UnauthorizedException("GitHub token exchange failed with HTTP " + response.statusCode());
            }

            JsonNode root = objectMapper.readTree(response.body());
            String accessToken = root.path("access_token").asText("");
            if (accessToken.isBlank()) {
                String err = root.path("error_description").asText(root.path("error").asText("missing access_token"));
                throw new UnauthorizedException("GitHub OAuth token exchange rejected: " + err);
            }
            return accessToken;
        } catch (UnauthorizedException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new UnauthorizedException("Failed contacting GitHub OAuth token endpoint: " + ex.getMessage());
        }
    }

    private JsonNode fetchGitHubUserProfile(String accessToken) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(userApiUrl))
                    .timeout(Duration.ofSeconds(10))
                    .header("Authorization", "Bearer " + accessToken)
                    .header("Accept", "application/vnd.github+json")
                    .header("User-Agent", "CloudForge-ControlPlane")
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new UnauthorizedException("GitHub user profile request failed with HTTP " + response.statusCode());
            }
            return objectMapper.readTree(response.body());
        } catch (UnauthorizedException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new UnauthorizedException("Failed fetching GitHub user profile: " + ex.getMessage());
        }
    }

    private static String nullableText(JsonNode node) {
        return (node == null || node.isNull()) ? null : node.asText();
    }

    private static String urlEncode(String value) {
        return URLEncoder.encode(value == null ? "" : value, StandardCharsets.UTF_8);
    }
}
