# =============================================================================
# Stage 1: Build
# Uses a full JDK 21 + Maven image purely to compile and package the jar.
# This stage's layers (Maven cache, source tree, compiled .class files) are
# discarded from the final image -- they never ship to production.
# =============================================================================
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /build

# Copy POM first and pre-fetch dependencies into a cached layer. As long as
# pom.xml doesn't change, Docker reuses this layer on rebuilds instead of
# re-downloading JUnit etc. every time application source changes.
COPY pom.xml .
RUN mvn -B dependency:go-offline

# Now copy the actual source and build the runnable jar.
COPY src ./src
RUN mvn -B clean package -DskipTests

# =============================================================================
# Stage 2: Runtime
# A minimal JRE-only image. No Maven, no build tools, no source code --
# just the JVM and the single jar this project produces.
# =============================================================================
FROM eclipse-temurin:21-jre-jammy AS runtime

WORKDIR /app

# Create a dedicated, unprivileged user instead of running as root.
RUN useradd --system --create-home --shell /usr/sbin/nologin loomwal

# Copy only the final runnable artifact from the build stage.
COPY --from=build /build/target/loom-wal.jar /app/loom-wal.jar

# Default WAL data directory inside the container. Mount a volume here in
# production so segment files survive container restarts/recreations.
RUN mkdir -p /app/data && chown -R loomwal:loomwal /app

USER loomwal

# 9000: client/replication TCP port for the binary WAL protocol (leader or follower mode).
# Expose a second common port (9001) for clusters that run leader+follower
# processes side by side during local multi-container testing.
EXPOSE 9000 9001

# Defaults: leader mode, virtual threads, port 9000, data persisted under /app/data.
# Override any of these at `docker run` time, e.g.:
#   docker run -p 9000:9000 loom-wal --mode=follower --port=9000
ENV MODE=leader
ENV PORT=9000
ENV THREADS=virtual
ENV DATA_DIR=/app/data

# Use the shell form via ENTRYPOINT+CMD split so env vars above are easy to
# override at `docker run` without rebuilding the image, while still allowing
# users to pass through extra flags as extra `docker run` arguments.
ENTRYPOINT ["sh", "-c", "java -jar /app/loom-wal.jar --mode=$MODE --port=$PORT --threads=$THREADS --data-dir=$DATA_DIR \"$@\"", "--"]
