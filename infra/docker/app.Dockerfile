# Runtime image for the three Spring Boot services (docs/03 §1: one image per service, the same image for
# collector-1/2 and processor-1/2). Packages a jar built by Gradle (./gradlew bootJar):
#   build context = <module>/build/libs, build arg APP_JAR = the boot jar's file name (see compose.yaml).
ARG JAVA_RUNTIME_IMAGE=eclipse-temurin:21.0.13_9-jre-noble
FROM ${JAVA_RUNTIME_IMAGE}

ARG APP_JAR
RUN test -n "${APP_JAR}" || { echo "build arg APP_JAR is required" >&2; exit 1; } \
    && groupadd --system app && useradd --system --gid app --no-create-home app
WORKDIR /app
COPY ${APP_JAR} /app/app.jar
USER app

# Heap and other JVM options: JAVA_TOOL_OPTIONS (Compose sets an explicit -Xmx per service).
ENV TZ=UTC \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -Duser.timezone=UTC"
EXPOSE 8080
# Exec form: the JVM is PID 1 and receives SIGTERM -> Spring graceful shutdown.
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
