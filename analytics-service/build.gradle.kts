// Owned by Sasha (Analytics API, PostgreSQL/Flyway, ClickHouse queries).
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.spring)
    alias(libs.plugins.spring.boot)
}

// Keep Docker tests opt-in while allowing the workspace's required "gradlew.bat test"
// entry point. The root integrationTest task continues to work unchanged.
tasks.named<Test>("test") {
    if (providers.gradleProperty("analyticsPostgresIntegration").orNull == "true") {
        useJUnitPlatform {
            // Use a JDK collection so Gradle does not need Kotlin's EmptySet at execution time.
            excludeTags = HashSet<String>()
            includeTags("integration")
        }
    }
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.spring.boot.starter.web)
    implementation(libs.spring.boot.starter.actuator)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.validation)
    implementation(libs.jackson.kotlin)
    implementation(libs.kotlin.reflect)
    implementation(libs.flyway.core)
    implementation(libs.flyway.postgresql)
    implementation(libs.clickhouse.jdbc)
    runtimeOnly(libs.postgresql)
    runtimeOnly(libs.micrometer.prometheus)

    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.boot.testcontainers)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.clickhouse)
    // S05 fault acceptance runs the real, unchanged Processor in a separate test context.
    testImplementation(project(":event-processor"))
    testImplementation(project(":event-contracts"))
    testImplementation(libs.spring.kafka)
    testImplementation(libs.testcontainers.kafka)
    testRuntimeOnly(libs.junit.platform.launcher)
}
