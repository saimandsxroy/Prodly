package com.cloudforge.controlplane.config;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.autoconfigure.metrics.MeterRegistryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenTelemetryConfig {

    @Bean
    public MeterRegistryCustomizer<MeterRegistry> cloudForgeCommonTags(
            @Value("${spring.application.name:cloudforge-control-plane}") String serviceName) {
        return registry -> registry.config().commonTags("service", serviceName);
    }
}
