# ============================
# Stage 1: Build with Maven
# ============================
FROM maven:3.9.6-eclipse-temurin-21 AS build

WORKDIR /workspace

# Copy pom.xml first for caching
COPY pom.xml .

# Download dependencies without building
RUN mvn dependency:go-offline -B

# Copy source
COPY src ./src

# Build application
RUN mvn clean package -DskipTests -B


# ============================
# Stage 2: Runtime Image (Debian-based, NOT Alpine)
# ============================
FROM eclipse-temurin:21-jre

# Create non-root user
RUN useradd -ms /bin/bash appuser

WORKDIR /opt/app

# Copy built jar
COPY --from=build /workspace/target/pms-trade-capture-*.jar app.jar

# Permissions
RUN chown -R appuser:appuser /opt/app

USER appuser

EXPOSE 8082

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider http://localhost:8082/actuator/health || exit 1

ENTRYPOINT ["sh", "-c", "java -XX:+UseContainerSupport -Xms256m -Xmx1g -jar /opt/app/app.jar"]
