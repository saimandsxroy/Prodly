package com.cloudforge.fluxcore.security;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogSanitizerTest {

    @Test
    void redactsBearerTokensPasswordsJdbcUrlsAndEnvSecrets() {
        String dummyGoogleKey = "AIza" + "SyDummyKeyValueForTesting1234567890";
        String raw = "Calling API with Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig "
                + "and Bearer tok_abc123XYZ "
                + "against jdbc:postgresql://cloudforge:superSecret99@db.internal:5432/prod?password=dbPass42&ssl=true "
                + "GEMINI_API_KEY=" + dummyGoogleKey + " "
                + "AWS_SECRET_ACCESS_KEY=\"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\" "
                + "DB_PASSWORD='my-pg-password' "
                + "{\"client_secret\": \"topsecret-value-1\"}";

        String sanitized = LogSanitizer.sanitize(raw);

        assertFalse(sanitized.contains("eyJhbGciOiJIUzI1NiJ9"));
        assertFalse(sanitized.contains("tok_abc123XYZ"));
        assertFalse(sanitized.contains("superSecret99"));
        assertFalse(sanitized.contains("dbPass42"));
        assertFalse(sanitized.contains(dummyGoogleKey));
        assertFalse(sanitized.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"));
        assertFalse(sanitized.contains("my-pg-password"));
        assertFalse(sanitized.contains("topsecret-value-1"));

        assertTrue(sanitized.contains("jdbc:postgresql://cloudforge:[REDACTED]@db.internal:5432/prod?password=[REDACTED]&ssl=true"));
        assertTrue(sanitized.contains("GEMINI_API_KEY=[REDACTED]"));
        assertTrue(sanitized.contains("AWS_SECRET_ACCESS_KEY=\"[REDACTED]\""));
        assertTrue(sanitized.contains("DB_PASSWORD='[REDACTED]'"));
        assertTrue(sanitized.contains("Authorization: Bearer [REDACTED]"));
    }

    @Test
    void redactsKnownSecretValuesAndPrivateKeys() {
        String raw = "Error connecting with value MyRawSecretValue99\n"
                + "-----BEGIN " + "RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA...\n-----END " + "RSA PRIVATE KEY-----";

        List<String> secrets = LogSanitizer.extractSensitiveValues(Map.of(
                "APP_PORT", "8080",
                "STRIPE_SECRET", "MyRawSecretValue99"));

        assertEquals(List.of("MyRawSecretValue99"), secrets);

        String sanitized = LogSanitizer.sanitize(raw, secrets);
        assertFalse(sanitized.contains("MyRawSecretValue99"));
        assertFalse(sanitized.contains("MIIEowIBAAKCAQEA"));
        assertTrue(sanitized.contains("[REDACTED]"));
        assertTrue(sanitized.contains("[REDACTED_PRIVATE_KEY]"));
    }
}
