package com.cloudforge.controlplane.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

/**
 * Extracts and verifies HS256 session JWTs from {@code Authorization: Bearer} headers or
 * {@code cf_session} cookies, optionally enforcing authentication on {@code /api/v1/**}.
 */
@Component
public class OAuthSessionFilter extends OncePerRequestFilter {

    public static final String SESSION_COOKIE_NAME = "cf_session";
    public static final String ATTR_AUTHENTICATED_USER = "cloudforge.authenticatedUser";

    private final JwtSessionService jwtSessionService;
    private final ObjectMapper objectMapper;
    private final boolean enforceAuth;

    public OAuthSessionFilter(
            JwtSessionService jwtSessionService,
            ObjectMapper objectMapper,
            @Value("${cloudforge.auth.enforce:false}") boolean enforceAuth) {
        this.jwtSessionService = jwtSessionService;
        this.objectMapper = objectMapper;
        this.enforceAuth = enforceAuth;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        Optional<JwtSessionService.AuthenticatedUser> user = extractToken(request)
                .flatMap(jwtSessionService::verifyToken);

        user.ifPresent(auth -> {
            request.setAttribute(ATTR_AUTHENTICATED_USER, auth);
            MDC.put("userId", auth.login());
        });

        try {
            if (enforceAuth && requiresAuthentication(request) && user.isEmpty()) {
                response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                objectMapper.writeValue(response.getWriter(), Map.of(
                        "status", 401,
                        "error", "UNAUTHORIZED",
                        "message", "Valid GitHub OAuth session token required",
                        "timestamp", Instant.now().toString()));
                return;
            }
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove("userId");
        }
    }

    private static boolean requiresAuthentication(HttpServletRequest request) {
        if ("OPTIONS".equalsIgnoreCase(request.getMethod())) {
            return false;
        }
        String path = request.getRequestURI();
        if (!path.startsWith("/api/v1/")) {
            return false;
        }
        return !path.equals("/api/v1/health") && !path.startsWith("/api/v1/auth/");
    }

    private static Optional<String> extractToken(HttpServletRequest request) {
        String authHeader = request.getHeader("Authorization");
        if (authHeader != null && authHeader.regionMatches(true, 0, "Bearer ", 0, 7)) {
            String token = authHeader.substring(7).trim();
            if (!token.isEmpty()) {
                return Optional.of(token);
            }
        }
        Cookie[] cookies = request.getCookies();
        if (cookies != null) {
            for (Cookie cookie : cookies) {
                if (SESSION_COOKIE_NAME.equals(cookie.getName())
                        && cookie.getValue() != null
                        && !cookie.getValue().isBlank()) {
                    return Optional.of(cookie.getValue().trim());
                }
            }
        }
        return Optional.empty();
    }
}
