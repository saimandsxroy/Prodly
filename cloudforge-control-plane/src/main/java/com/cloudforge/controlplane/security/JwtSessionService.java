package com.cloudforge.controlplane.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Issues and validates HS256-signed JWT session tokens for authenticated GitHub OAuth users.
 */
@Service
public class JwtSessionService {

    public record AuthenticatedUser(
            UUID userId,
            long githubId,
            String login,
            Instant expiresAt
    ) {
    }

    public record IssuedToken(
            String token,
            Instant expiresAt
    ) {
    }

    private static final String JWT_HEADER_JSON = "{\"alg\":\"HS256\",\"typ\":\"JWT\"}";
    private static final String DEV_FALLBACK_JWT_SECRET = "cloudforge-local-dev-jwt-signing-secret";

    private final byte[] hmacKeyBytes;
    private final long sessionTtlSeconds;
    private final ObjectMapper objectMapper;

    public JwtSessionService(
            ObjectMapper objectMapper,
            @Value("${cloudforge.auth.jwt-secret:}") String configuredSecret,
            @Value("${cloudforge.auth.session-ttl-seconds:86400}") long sessionTtlSeconds) {
        this.objectMapper = objectMapper;
        this.sessionTtlSeconds = Math.max(60L, sessionTtlSeconds);
        String source = (configuredSecret != null && !configuredSecret.isBlank())
                ? configuredSecret.trim()
                : DEV_FALLBACK_JWT_SECRET;
        this.hmacKeyBytes = sha256(source);
    }

    public IssuedToken issueToken(UUID userId, long githubId, String login) {
        Instant now = Instant.now();
        Instant expiresAt = now.plusSeconds(sessionTtlSeconds);
        try {
            String headerB64 = base64Url(JWT_HEADER_JSON.getBytes(StandardCharsets.UTF_8));
            Map<String, Object> claims = new LinkedHashMap<>();
            claims.put("sub", userId.toString());
            claims.put("githubId", githubId);
            claims.put("login", login);
            claims.put("iat", now.getEpochSecond());
            claims.put("exp", expiresAt.getEpochSecond());
            String payloadB64 = base64Url(objectMapper.writeValueAsBytes(claims));
            String signingInput = headerB64 + "." + payloadB64;
            String signatureB64 = base64Url(signHmacSha256(signingInput));
            return new IssuedToken(signingInput + "." + signatureB64, expiresAt);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to issue session JWT", ex);
        }
    }

    public Optional<AuthenticatedUser> verifyToken(String token) {
        if (token == null || token.isBlank()) {
            return Optional.empty();
        }
        String[] parts = token.trim().split("\\.");
        if (parts.length != 3) {
            return Optional.empty();
        }
        try {
            String signingInput = parts[0] + "." + parts[1];
            byte[] expectedSig = signHmacSha256(signingInput);
            byte[] actualSig = Base64.getUrlDecoder().decode(parts[2]);
            if (!MessageDigest.isEqual(expectedSig, actualSig)) {
                return Optional.empty();
            }

            byte[] payloadBytes = Base64.getUrlDecoder().decode(parts[1]);
            JsonNode claims = objectMapper.readTree(payloadBytes);
            long expEpoch = claims.path("exp").asLong(0L);
            Instant expiresAt = Instant.ofEpochSecond(expEpoch);
            if (!expiresAt.isAfter(Instant.now())) {
                return Optional.empty();
            }

            UUID userId = UUID.fromString(claims.path("sub").asText());
            long githubId = claims.path("githubId").asLong();
            String login = claims.path("login").asText();
            if (login == null || login.isBlank()) {
                return Optional.empty();
            }
            return Optional.of(new AuthenticatedUser(userId, githubId, login, expiresAt));
        } catch (Exception ex) {
            return Optional.empty();
        }
    }

    private byte[] signHmacSha256(String input) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(hmacKeyBytes, "HmacSHA256"));
        return mac.doFinal(input.getBytes(StandardCharsets.UTF_8));
    }

    private static String base64Url(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static byte[] sha256(String text) {
        try {
            return MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8));
        } catch (Exception ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
