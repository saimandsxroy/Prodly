package com.cloudforge.controlplane.security;

import com.cloudforge.controlplane.domain.DeploymentConfigEntity;
import com.cloudforge.controlplane.repository.DeploymentConfigRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Ensures any Flyway-seeded plaintext {@code deployment_configs} rows are encrypted
 * in-place with AES-256-GCM at application startup.
 */
@Component
public class ConfigEncryptionInitializer {

    private static final Logger log = LoggerFactory.getLogger(ConfigEncryptionInitializer.class);

    private final DeploymentConfigRepository configRepository;
    private final ConfigEncryptionService encryptionService;

    public ConfigEncryptionInitializer(
            DeploymentConfigRepository configRepository,
            ConfigEncryptionService encryptionService) {
        this.configRepository = configRepository;
        this.encryptionService = encryptionService;
    }

    @EventListener(ApplicationReadyEvent.class)
    @Transactional
    public void encryptSeededPlaintextConfigs() {
        int encryptedCount = 0;
        for (DeploymentConfigEntity cfg : configRepository.findAll()) {
            String current = cfg.getEnvVarsEncrypted();
            if (current != null && !current.isBlank() && !encryptionService.isEncrypted(current)) {
                cfg.updateSettings(encryptionService.encrypt(current), null, null);
                configRepository.save(cfg);
                encryptedCount++;
            }
        }
        if (encryptedCount > 0) {
            log.info("Encrypted {} unencrypted seeded deployment_configs rows using AES-256-GCM", encryptedCount);
        }
    }
}
