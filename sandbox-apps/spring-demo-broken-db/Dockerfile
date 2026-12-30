FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /build
COPY src/App.java .
RUN mkdir -p out && javac -d out App.java

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
WORKDIR /app
COPY --from=build /build/out /app
USER appuser
EXPOSE 8080
CMD ["java", "-cp", "/app", "App"]
