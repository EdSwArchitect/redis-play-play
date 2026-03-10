# =============================================================================
# Build stage
# =============================================================================
FROM maven:3.9.6-eclipse-temurin-17 AS builder

WORKDIR /build

# Cache Maven dependencies separately from source
COPY pom.xml .
RUN mvn dependency:go-offline -q

# Compile and package
COPY src ./src
RUN mvn package -DskipTests -q

# =============================================================================
# Runtime stage — minimal, non-root, Java 17
# =============================================================================
FROM gcr.io/distroless/java17-debian12:nonroot

LABEL maintainer="platform-team" \
      app="kafka-redis-bridge" \
      version="1.0.0"

WORKDIR /app

COPY --from=builder /build/target/kafka-redis-bridge-1.0.0.jar app.jar

# :nonroot tag enforces non-root user (UID 65532)
# Expose Prometheus metrics port
EXPOSE 9090

ENTRYPOINT ["java", \
  "-XX:+UseZGC", \
  "-XX:MaxRAMPercentage=75.0", \
  "-Dfile.encoding=UTF-8", \
  "-jar", "app.jar"]
