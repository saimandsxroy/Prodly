package com.cloudforge.controlplane.security;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfigEncryptionServiceTest {

    @Test
    void encryptsAndDecryptsWithUniqueRandomIvs() {
        ConfigEncryptionService service = new ConfigEncryptionService("my-strong-test-key-32chars!!");
        String plaintext = "DB_HOST=postgres\nDB_PASSWORD=super-secret-pass";

        String cipher1 = service.encrypt(plaintext);
        String cipher2 = service.encrypt(plaintext);

        assertTrue(cipher1.startsWith(ConfigEncryptionService.CIPHER_PREFIX));
        assertTrue(cipher2.startsWith(ConfigEncryptionService.CIPHER_PREFIX));
        assertNotEquals(cipher1, cipher2, "Each AES-GCM encryption must generate a fresh random IV");

        assertEquals(plaintext, service.decrypt(cipher1));
        assertEquals(plaintext, service.decrypt(cipher2));

        String encryptedMap = service.encryptEnvMap(Map.of(
                "API_KEY", "secret-123",
                "DB_PORT", "5432"));
        Map<String, String> decryptedMap = service.decryptToEnvMap(encryptedMap);
        assertEquals("secret-123", decryptedMap.get("API_KEY"));
        assertEquals("5432", decryptedMap.get("DB_PORT"));
    }

    @Test
    void rejectsTamperedCiphertextAndWrongKey() {
        ConfigEncryptionService serviceA = new ConfigEncryptionService("key-alpha");
        ConfigEncryptionService serviceB = new ConfigEncryptionService("key-beta");

        String ciphertext = serviceA.encrypt("SECRET=123456");
        assertThrows(IllegalStateException.class, () -> serviceB.decrypt(ciphertext));

        String tampered = ciphertext.substring(0, ciphertext.length() - 2) + "AA";
        assertThrows(IllegalStateException.class, () -> serviceA.decrypt(tampered));
    }
}
