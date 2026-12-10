# Event Collector runtime image (docs/03 §1: one image for collector-1/2).
# Build the jar first: ./gradlew :event-collector:bootJar  (Compose: see README)
ARG JAVA_RUNTIME_IMAGE=eclipse-temurin:21.0.13_9-jre-noble
FROM ${JAVA_RUNTIME_IMAGE}

RUN groupadd --system app && useradd --system --gid app --no-create-home app
WORKDIR /app
COPY build/libs/event-collector.jar /app/app.jar
USER app

ENV TZ=UTC \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -Duser.timezone=UTC"
EXPOSE 8080
# Exec form: the JVM is PID 1 and gets SIGTERM → Spring graceful shutdown.
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
