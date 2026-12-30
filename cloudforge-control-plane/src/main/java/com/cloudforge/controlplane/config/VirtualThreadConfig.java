package com.cloudforge.controlplane.config;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.boot.task.SimpleAsyncTaskExecutorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

/**
 * Configures virtual-thread execution and request MDC propagation ({@code traceId},
 * {@code deploymentId}, {@code workerId}) for structured JSON logging.
 */
@Configuration
public class VirtualThreadConfig {

    @Bean(name = "applicationTaskExecutor")
    public AsyncTaskExecutor applicationTaskExecutor(SimpleAsyncTaskExecutorBuilder builder) {
        return builder.virtualThreads(true).threadNamePrefix("cf-vt-").build();
    }

    @Bean
    public OncePerRequestFilter mdcCorrelationFilter() {
        return new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(
                    HttpServletRequest request,
                    HttpServletResponse response,
                    FilterChain filterChain) throws ServletException, IOException {
                String existingTraceId = MDC.get("traceId");
                String traceId = headerOrFallback(request, "X-Trace-Id", existingTraceId);
                if (traceId == null || traceId.isBlank()) {
                    traceId = UUID.randomUUID().toString();
                }

                putIfPresent("traceId", traceId);
                putIfPresent("deploymentId", request.getHeader("X-Deployment-Id"));
                putIfPresent("workerId", request.getHeader("X-Worker-Id"));
                response.setHeader("X-Trace-Id", traceId);

                try {
                    filterChain.doFilter(request, response);
                } finally {
                    MDC.remove("traceId");
                    MDC.remove("deploymentId");
                    MDC.remove("workerId");
                }
            }

            private static String headerOrFallback(HttpServletRequest req, String header, String fallback) {
                String value = req.getHeader(header);
                return (value != null && !value.isBlank()) ? value : fallback;
            }

            private static void putIfPresent(String key, String value) {
                if (value != null && !value.isBlank()) {
                    MDC.put(key, value);
                }
            }
        };
    }
}
