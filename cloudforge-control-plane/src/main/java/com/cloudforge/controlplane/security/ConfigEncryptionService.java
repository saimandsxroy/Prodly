package com.cloudforge.controlplane.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * AES-256-GCM encryption service for {@code deployment_configs.env_vars_encrypted}.
 * Keys are loaded from {@code CLOUDFORGE_ENCRYPTION_KEY} with a deterministic local dev fallback.
 */
@Service
public class ConfigEncryptionService {

    public static final String CIPHER_PREFIX = "enc:v1:";

    private static final Logger log = LoggerFactory.getLogger(ConfigEncryptionService.class);
    private static final String DEFAULT_DEV_PASSPHRASE = "cloudforge-local-dev-aes256-fallback-key";
    private static final int GCM_IV_LENGTH_BYTES = 12;
    private static final int GCM_TAG_LENGTH_BITS = 128;

    private final SecretKey secretKey;
    private final SecureRandom secureRandom = new SecureRandom();

    public ConfigEncryptionService(
            @Value("${cloudforge.security.encryption-key:}") String configuredKey) {
        this.secretKey = deriveAes256Key(configuredKey);
    }

    public String encrypt(String plaintext) {
        if (plaintext == null || plaintext.isEmpty()) {
            return "";
        }
        if (isEncrypted(plaintext)) {
            return plaintext;
        }
        try {
            byte[] iv = new byte[GCM_IV_LENGTH_BYTES];
            secureRandom.nextBytes(iv);

            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));
            byte[] ciphertext = cipher.doFinal(plaintext.getBytes(StandardCharsets.UTF_8));

            byte[] combined = new byte[iv.length + ciphertext.length];
            System.arraycopy(iv, 0, combined, 0, iv.length);
            System.arraycopy(ciphertext, 0, combined, iv.length, ciphertext.length);

            return CIPHER_PREFIX + Base64.getEncoder().encodeToString(combined);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to encrypt deployment configuration", ex);
        }
    }

    public String decrypt(String storedValue) {
        if (storedValue == null || storedValue.isEmpty()) {
            return "";
        }
        if (!isEncrypted(storedValue)) {
            return storedValue;
        }
        try {
            String encoded = storedValue.substring(CIPHER_PREFIX.length());
            byte[] combined = Base64.getDecoder().decode(encoded);
            if (combined.length <= GCM_IV_LENGTH_BYTES) {
                throw new IllegalArgumentException("Malformed encrypted payload");
            }

            byte[] iv = new byte[GCM_IV_LENGTH_BYTES];
            byte[] ciphertext = new byte[combined.length - GCM_IV_LENGTH_BYTES];
            System.arraycopy(combined, 0, iv, 0, GCM_IV_LENGTH_BYTES);
            System.arraycopy(combined, GCM_IV_LENGTH_BYTES, ciphertext, 0, ciphertext.length);

            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));
            byte[] plainBytes = cipher.doFinal(ciphertext);
            return new String(plainBytes, StandardCharsets.UTF_8);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to decrypt deployment configuration", ex);
        }
    }

    public boolean isEncrypted(String storedValue) {
        return storedValue != null && storedValue.startsWith(CIPHER_PREFIX);
    }

    public String encryptEnvMap(Map<String, String> envVars) {
        return encrypt(serializeEnvMap(envVars));
    }

    public Map<String, String> decryptToEnvMap(String storedValue) {
        return parseEnvMap(decrypt(storedValue));
    }

    public static String serializeEnvMap(Map<String, String> envVars) {
        if (envVars == null || envVars.isEmpty()) {
            return "";
        }
        return envVars.entrySet().stream()
                .filter(e -> e.getKey() != null && !e.getKey().isBlank())
                .map(e -> e.getKey().trim() + "=" + (e.getValue() == null ? "" : e.getValue()))
                .collect(Collectors.joining("\n"));
    }

    public static Map<String, String> parseEnvMap(String rawPlaintext) {
        Map<String, String> result = new LinkedHashMap<>();
        if (rawPlaintext == null || rawPlaintext.isBlank()) {
            return result;
        }
        // Support both newline-delimited (preferred) and legacy comma-delimited KEY=VAL seeds
        String[] lines = rawPlaintext.contains("\n")
                ? rawPlaintext.split("\\R")
                : rawPlaintext.split(",");
        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq > 0) {
                result.put(trimmed.substring(0, eq).trim(), trimmed.substring(eq + 1).trim());
            }
        }
        return result;
    }

    private static SecretKey deriveAes256Key(String configuredKey) {
        String source = configuredKey;
        if (source == null || source.isBlank()) {
            log.warn("CLOUDFORGE_ENCRYPTION_KEY is not set; using deterministic local development fallback key");
            source = DEFAULT_DEV_PASSPHRASE;
        } else {
            source = source.trim();
            try {
                byte[] decoded = Base64.getDecoder().decode(source);
                if (decoded.length == 32) {
                    return new SecretKeySpec(decoded, "AES");
                }
            } catch (IllegalArgumentException ignored) {
                // Fall back to SHA-256 key derivation from passphrase
            }
        }

        try {
            byte[] keyBytes = MessageDigest.getInstance("SHA-256")
                    .digest(source.getBytes(StandardCharsets.UTF_8));
            return new SecretKeySpec(keyBytes, "AES");
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable in JVM", ex);
        }
    }
}
