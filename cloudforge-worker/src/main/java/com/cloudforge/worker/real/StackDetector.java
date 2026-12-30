package com.cloudforge.worker.real;

import com.cloudforge.proto.orchestrator.v1.LogStream;
import com.cloudforge.worker.step.StepExecutionBackend.LogEmitter;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Inspects cloned workspace descriptors ({@code Dockerfile}, {@code pom.xml}, {@code package.json})
 * and generates a secure non-root multi-stage {@code Dockerfile} when none is present.
 */
@Component
public class StackDetector {

    public Map<String, String> detectAndPrepareDockerfile(
            Path workspace,
            int defaultPort,
            LogEmitter logEmitter) throws IOException {
        boolean hasDockerfile = Files.isRegularFile(workspace.resolve("Dockerfile"));
        boolean hasPom = Files.isRegularFile(workspace.resolve("pom.xml"));
        boolean hasPackageJson = Files.isRegularFile(workspace.resolve("package.json"));
        boolean hasJavaSrc = Files.isRegularFile(workspace.resolve("src/App.java"));

        String runtime;
        int exposedPort = defaultPort > 0 ? defaultPort : 8080;

        if (hasPom) {
            runtime = "java-maven";
        } else if (hasPackageJson) {
            runtime = "nodejs";
            if (defaultPort <= 0) {
                exposedPort = 3000;
            }
        } else if (hasJavaSrc) {
            runtime = "java-httpserver";
        } else if (hasDockerfile) {
            runtime = "dockerfile-custom";
        } else {
            throw new IllegalStateException("Unsupported repository stack: no Dockerfile, pom.xml, or package.json found");
        }

        logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                "[DETECT_STACK] dockerfile_present=" + hasDockerfile
                        + " runtime=" + runtime
                        + " exposed_port=" + exposedPort);

        if (!hasDockerfile) {
            String generatedDockerfile = generateDockerfile(runtime, exposedPort);
            Files.writeString(workspace.resolve("Dockerfile"), generatedDockerfile, StandardCharsets.UTF_8);
            logEmitter.emit(LogStream.LOG_STREAM_STDOUT,
                    "[DETECT_STACK] Generated secure multi-stage non-root Dockerfile for runtime=" + runtime);
        }

        Map<String, String> outputs = new LinkedHashMap<>();
        outputs.put("dockerfile_present", String.valueOf(hasDockerfile));
        outputs.put("runtime", runtime);
        outputs.put("exposed_port", String.valueOf(exposedPort));
        return outputs;
    }

    private static String generateDockerfile(String runtime, int port) {
        return switch (runtime) {
            case "java-maven" -> """
                    FROM maven:3.9-eclipse-temurin-21-alpine AS build
                    WORKDIR /build
                    COPY pom.xml .
                    COPY src ./src
                    RUN mvn -B -DskipTests package

                    FROM eclipse-temurin:21-jre-alpine
                    RUN addgroup -S appgroup && adduser -S appuser -G appgroup
                    WORKDIR /app
                    COPY --from=build /build/target/*.jar /app/app.jar
                    USER appuser
                    EXPOSE %d
                    CMD ["java", "-jar", "/app/app.jar"]
                    """.formatted(port);
            case "nodejs" -> """
                    FROM node:20-alpine AS build
                    WORKDIR /build
                    COPY package*.json ./
                    RUN npm ci --omit=dev

                    FROM node:20-alpine
                    WORKDIR /app
                    COPY --from=build /build/node_modules ./node_modules
                    COPY . .
                    USER node
                    EXPOSE %d
                    CMD ["npm", "start"]
                    """.formatted(port);
            default -> """
                    FROM eclipse-temurin:21-jdk-alpine AS build
                    WORKDIR /build
                    COPY src/App.java .
                    RUN mkdir -p out && javac -d out App.java

                    FROM eclipse-temurin:21-jre-alpine
                    RUN addgroup -S appgroup && adduser -S appuser -G appgroup
                    WORKDIR /app
                    COPY --from=build /build/out /app
                    USER appuser
                    EXPOSE %d
                    CMD ["java", "-cp", "/app", "App"]
                    """.formatted(port);
        };
    }
}
