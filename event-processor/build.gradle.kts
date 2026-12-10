plugins {
    java
    alias(libs.plugins.spring.boot)
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":event-contracts"))
    // Spring MVC only serves Actuator (health probes for Compose/HAProxy-style checks, /actuator/prometheus).
    implementation(libs.spring.boot.starter.web)
    implementation(libs.spring.boot.starter.actuator)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.kafka)
    implementation(libs.clickhouse.jdbc)
    runtimeOnly(libs.micrometer.prometheus)

    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.boot.testcontainers)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.testcontainers.clickhouse)
    testRuntimeOnly(libs.junit.platform.launcher)
}

// Version-free name: the Compose build passes it to infra/docker/app.Dockerfile as APP_JAR.
tasks.bootJar {
    archiveFileName.set("event-processor.jar")
}
