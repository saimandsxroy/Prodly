package com.cloudforge.fluxcore.security;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pure deterministic log redactor sanitizing Bearer tokens, passwords, JDBC/database credentials,
 * cloud/GitHub API keys, private key blocks, and sensitive environment variable values before
 * logs leave the worker or persist to PostgreSQL.
 */
public final class LogSanitizer {

    public static final String REDACTED = "[REDACTED]";

    private static final Pattern BEARER_PATTERN = Pattern.compile(
            "(?i)(\\bAuthorization\\s*:\\s*Bearer\\s+|\\bBearer\\s+)([A-Za-z0-9\\-._~+/]+=*)");

    private static final Pattern URI_CREDENTIALS_PATTERN = Pattern.compile(
            "(?i)((?:jdbc:)?[a-z][a-z0-9+.-]*://[^\\s/@:]+:)([^@\\s/]+)(@)");

    private static final Pattern QUERY_SECRET_PATTERN = Pattern.compile(
            "(?i)([?&](?:password|pwd|pass|token|secret|api_key|apikey|access_token)=)([^&\\s\"']+)");

    private static final Pattern KEY_VALUE_QUOTED_DOUBLE = Pattern.compile(
            "(?i)(\"?\\b[A-Z0-9_]*(?:_KEY|_SECRET|_PASSWORD|_PASS|_PWD|_TOKEN|PASSWORD|SECRET|API_KEY|ACCESS_KEY|PRIVATE_KEY|AUTH_TOKEN|CLIENT_SECRET)\\b\"?\\s*[:=]\\s*\")(?!\\[REDACTED\\])([^\"]*)(\")");

    private static final Pattern KEY_VALUE_QUOTED_SINGLE = Pattern.compile(
            "(?i)('?\\b[A-Z0-9_]*(?:_KEY|_SECRET|_PASSWORD|_PASS|_PWD|_TOKEN|PASSWORD|SECRET|API_KEY|ACCESS_KEY|PRIVATE_KEY|AUTH_TOKEN|CLIENT_SECRET)\\b'?\\s*[:=]\\s*')(?!\\[REDACTED\\])([^']*)(')");

    private static final Pattern KEY_VALUE_UNQUOTED = Pattern.compile(
            "(?i)(\\b[A-Z0-9_]*(?:_KEY|_SECRET|_PASSWORD|_PASS|_PWD|_TOKEN|PASSWORD|SECRET|API_KEY|ACCESS_KEY|PRIVATE_KEY|AUTH_TOKEN|CLIENT_SECRET)\\b\\s*[:=]\\s*)(?!\\[REDACTED\\])([^\\s,;&\"'}]+)");

    private static final Pattern PRIVATE_KEY_BLOCK_PATTERN = Pattern.compile(
            "-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\\s\\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----");

    private static final Pattern KNOWN_PREFIX_PATTERN = Pattern.compile(
            "\\b(AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z\\-_]{20,}|ghp_[0-9A-Za-z]{20,}|github_pat_[0-9A-Za-z_]{20,}|sk-[0-9A-Za-z]{20,})\\b");

    private static final Pattern SENSITIVE_ENV_KEY_PATTERN = Pattern.compile(
            "(?i)^.*(_KEY|_SECRET|_PASSWORD|_PASS|_PWD|_TOKEN|PASSWORD|SECRET|CREDENTIAL|AUTH|DSN).*$");

    private LogSanitizer() {
    }

    public static String sanitize(String input) {
        return sanitize(input, List.of());
    }

    public static String sanitize(String input, Collection<String> knownSecretValues) {
        if (input == null || input.isEmpty()) {
            return input == null ? "" : "";
        }

        String sanitized = PRIVATE_KEY_BLOCK_PATTERN.matcher(input).replaceAll("[REDACTED_PRIVATE_KEY]");
        sanitized = URI_CREDENTIALS_PATTERN.matcher(sanitized).replaceAll("$1" + REDACTED + "$3");
        sanitized = QUERY_SECRET_PATTERN.matcher(sanitized).replaceAll("$1" + REDACTED);
        sanitized = BEARER_PATTERN.matcher(sanitized).replaceAll(
                mr -> Matcher.quoteReplacement(mr.group(1) + REDACTED));
        sanitized = KEY_VALUE_QUOTED_DOUBLE.matcher(sanitized).replaceAll("$1" + REDACTED + "$3");
        sanitized = KEY_VALUE_QUOTED_SINGLE.matcher(sanitized).replaceAll("$1" + REDACTED + "$3");
        sanitized = KEY_VALUE_UNQUOTED.matcher(sanitized).replaceAll("$1" + REDACTED);
        sanitized = KNOWN_PREFIX_PATTERN.matcher(sanitized).replaceAll(REDACTED);

        if (knownSecretValues != null) {
            for (String secret : knownSecretValues) {
                if (secret != null && secret.length() >= 4) {
                    sanitized = sanitized.replace(secret, REDACTED);
                }
            }
        }
        return sanitized;
    }

    public static List<String> extractSensitiveValues(Map<String, String> envConfig) {
        if (envConfig == null || envConfig.isEmpty()) {
            return List.of();
        }
        return envConfig.entrySet().stream()
                .filter(e -> isSensitiveKey(e.getKey()))
                .map(Map.Entry::getValue)
                .filter(v -> v != null && v.length() >= 4)
                .toList();
    }

    public static boolean isSensitiveKey(String key) {
        return key != null && SENSITIVE_ENV_KEY_PATTERN.matcher(key.trim()).matches();
    }
}
