plugins {
    java
    alias(libs.plugins.spring.boot)
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":event-contracts"))
    implementation(libs.spring.boot.starter.web)
    implementation(libs.spring.boot.starter.actuator)
    implementation(libs.spring.kafka)
    runtimeOnly(libs.micrometer.prometheus)

    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.boot.testcontainers)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
    testRuntimeOnly(libs.junit.platform.launcher)
}

// Version-free name: the Compose build passes it to infra/docker/app.Dockerfile as APP_JAR.
tasks.bootJar {
    archiveFileName.set("event-collector.jar")
}

// The HAProxy/Collector integration test (T17/T18) builds the image from infra/docker/app.Dockerfile.
tasks.named("integrationTest") {
    dependsOn(tasks.bootJar)
}
