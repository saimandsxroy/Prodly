package com.cloudforge.controlplane.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JwtSessionServiceTest {

    @Test
    void issuesVerifiesAndRejectsTamperedOrDifferentSecretTokens() {
        JwtSessionService service = new JwtSessionService(new ObjectMapper(), "jwt-secret-1", 3600L);
        UUID userId = UUID.randomUUID();
        JwtSessionService.IssuedToken issued = service.issueToken(userId, 4242L, "octocat");

        Optional<JwtSessionService.AuthenticatedUser> verified = service.verifyToken(issued.token());
        assertTrue(verified.isPresent());
        assertEquals(userId, verified.get().userId());
        assertEquals(4242L, verified.get().githubId());
        assertEquals("octocat", verified.get().login());

        String tampered = issued.token().substring(0, issued.token().length() - 2) + "xx";
        assertTrue(service.verifyToken(tampered).isEmpty());

        JwtSessionService otherSecret = new JwtSessionService(new ObjectMapper(), "jwt-secret-2", 3600L);
        assertTrue(otherSecret.verifyToken(issued.token()).isEmpty());
    }
}
