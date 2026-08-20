# Multi-stage build for job-orchestrator.
#
# Both stages use Eclipse Temurin's multi-arch images, which publish native linux/arm64
# variants — the build runs unemulated on Apple Silicon AND on OCI's Ampere A1 (aarch64)
# instances, which is exactly where this deploys.
#
# One image serves every role (api / worker / mock downstream); the role is chosen at runtime
# via environment (WORKER_ENABLED, WORKER_COUNT, ...) in docker-compose. One artifact to
# build, scan, and version — roles are configuration, not builds.

# ---- Stage 1: build (JDK + Maven wrapper) ----------------------------------------------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

# Dependency layer first: as long as pom.xml is unchanged, rebuilds skip the (slow)
# dependency download entirely and only recompile sources.
COPY mvnw pom.xml ./
COPY .mvn .mvn
RUN ./mvnw -B -q dependency:go-offline

COPY src src
# Tests run in CI / on the host, not inside every image build.
RUN ./mvnw -B -q package -DskipTests

# ---- Stage 2: runtime (JRE only) --------------------------------------------------------
FROM eclipse-temurin:21-jre AS runtime

# curl is the healthcheck probe (the JRE image ships without one).
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Run as a non-root system user: a compromised app can't touch the container's OS layer.
RUN useradd --system --uid 1001 --create-home orchestrator
USER orchestrator
WORKDIR /app

COPY --from=build /workspace/target/job-orchestrator-*.jar app.jar

EXPOSE 8080

# MaxRAMPercentage instead of a fixed -Xmx: the heap sizes itself to whatever memory limit
# the container is given, so the same image is correct on a laptop and a 24GB A1 instance.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "app.jar"]
