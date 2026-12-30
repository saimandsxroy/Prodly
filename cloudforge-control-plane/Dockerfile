FROM maven:3.9-eclipse-temurin-21-alpine AS build
WORKDIR /workspace

COPY pom.xml ./
COPY cloudforge-proto/pom.xml cloudforge-proto/pom.xml
COPY cloudforge-fluxcore/pom.xml cloudforge-fluxcore/pom.xml
COPY cloudforge-control-plane/pom.xml cloudforge-control-plane/pom.xml
COPY cloudforge-worker/pom.xml cloudforge-worker/pom.xml

RUN mvn -B -pl cloudforge-control-plane -am dependency:go-offline

COPY cloudforge-proto/src cloudforge-proto/src
COPY cloudforge-fluxcore/src cloudforge-fluxcore/src
COPY cloudforge-control-plane/src cloudforge-control-plane/src

RUN mvn -B -pl cloudforge-control-plane -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S cloudforge && adduser -S appuser -G cloudforge
WORKDIR /app
COPY --from=build /workspace/cloudforge-control-plane/target/cloudforge-control-plane-*.jar /app/app.jar
USER appuser
EXPOSE 8080 9090
ENTRYPOINT ["java", "-Duser.timezone=UTC", "-jar", "/app/app.jar"]
