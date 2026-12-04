# Stage 1: Build fat JAR with Gradle + JDK 21
FROM gradle:9.9.3-jdk21-alpine AS builder
WORKDIR /app

COPY build.gradle.kts settings.gradle.kts gradle.properties ./
COPY gradle ./gradle
COPY src ./src

RUN gradle test fatJar --no-daemon

# Stage 2: Minimal runtime image
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=builder /app/build/libs/quorum-lens-*-all.jar /app/quorum-lens.jar
COPY config/clusters.example.yaml /app/config/clusters.example.yaml

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "/app/quorum-lens.jar"]
CMD ["--demo", "--port=8080"]
