# syntax=docker/dockerfile:1
# Multi-stage build for the runtime images (select with --target orchestrator|worker|ui).
# Base images pinned by digest (resolved 2026-12-05): Temurin 21 on Ubuntu Noble; Node LTS
# (Alpine) to build the console; nginx-unprivileged (stable, Alpine) to serve it as non-root.

FROM eclipse-temurin:21-jdk-noble@sha256:43151467884a80872f6b3683c08969a8d07188ce3d0c357da52bb7e931c350c1 AS build
WORKDIR /src
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle gradle
COPY engine-core engine-core
COPY contracts contracts
COPY orchestrator orchestrator
COPY worker worker
COPY integration-tests integration-tests
COPY benchmarks/build.gradle.kts benchmarks/
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew --no-daemon --console=plain :orchestrator:bootJar :worker:installDist

FROM eclipse-temurin:21-jre-noble@sha256:d8c4be3c3bfbb003cf84ce7ad32dd73533cee8f21bd8a0a1f9a38eaddcdfd443 AS runtime-base
RUN groupadd --system --gid 10001 orchestrix \
 && useradd --system --uid 10001 --gid orchestrix --no-create-home --shell /usr/sbin/nologin orchestrix
WORKDIR /app
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"

FROM runtime-base AS orchestrator
COPY --from=build /src/orchestrator/build/libs/orchestrator-0.1.0-SNAPSHOT.jar /app/orchestrator.jar
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=10 \
  CMD curl -fsS http://localhost:8080/actuator/health/readiness || exit 1
ENTRYPOINT ["java", "-jar", "/app/orchestrator.jar"]

FROM runtime-base AS worker
COPY --from=build /src/worker/build/install/orchestrix-worker /app
USER 10001:10001
ENTRYPOINT ["/app/bin/orchestrix-worker"]

FROM node@sha256:454d0b047f8c94058fee4e5c4c05c6ff84eb61989321c334cbb6f343f295a9eb AS ui-build
WORKDIR /ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/tsconfig.json ui/vite.config.ts ui/index.html ./
COPY ui/src src
RUN npm test && npm run build

FROM nginxinc/nginx-unprivileged@sha256:f5116ed4606f3eb015dd4a8e28cb9b351476dc0ad4bc6e9f93b19cec130cdf03 AS ui
COPY ui/nginx/default.conf /etc/nginx/conf.d/default.conf
COPY --from=ui-build /ui/dist /usr/share/nginx/html
USER 101:101
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --retries=10 CMD wget -q -O /dev/null http://127.0.0.1:8080/ || exit 1
