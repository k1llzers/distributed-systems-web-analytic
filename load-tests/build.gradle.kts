// Ingestion load generator (Gatling Java DSL, src/gatling/java) + run setup and correctness oracle (src/main/java).
// Parameters: -Ploadtest.<name>=<value>, forwarded to the JVMs as system properties (see load-tests/README.md).
import io.gatling.gradle.GatlingPluginExtension
import io.gatling.gradle.GatlingRunTask

plugins {
    java
    alias(libs.plugins.gatling)
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":event-contracts"))
    implementation(libs.jackson.databind) // RunSummary: Prometheus API responses, oracle report
    // The gatling source set sees main's classes, not main's dependencies.
    gatlingImplementation(platform(libs.spring.boot.bom))
    gatlingImplementation(project(":event-contracts"))

    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.platform.launcher)
}

val runsDir = rootDir.resolve(providers.gradleProperty("loadtest.runsDir").getOrElse("load-tests/build/runs"))
val gitCommit = providers.exec {
    commandLine("git", "rev-parse", "--short", "HEAD")
    isIgnoreExitValue = true
}.standardOutput.asText.map { it.trim().ifEmpty { "unknown" } }
val loadTestProperties = providers.gradlePropertiesPrefixedBy("loadtest.").map { props ->
    props + mapOf("loadtest.runsDir" to runsDir.absolutePath, "loadtest.gitCommit" to gitCommit.get())
}

tasks.withType<GatlingRunTask>().configureEach {
    // Task values replace the `gatling` extension's defaults (which include required --add-opens flags):
    // start from the extension's values.
    val defaults = project.the<GatlingPluginExtension>()
    systemProperties = defaults.systemProperties.orEmpty() + loadTestProperties.get() + mapOf(
        // Client-side bound of one request: above HAProxy `timeout server 10s` and the Collector's send timeout.
        "gatling.http.requestTimeout" to (providers.gradleProperty("loadtest.requestTimeoutMs").getOrElse("15000")),
        "user.timezone" to "UTC",
    )
    jvmArgs = defaults.jvmArgs.orEmpty().filterNot { it.startsWith("-Xm") } +
        listOf("-Xms512m", "-Xmx" + providers.gradleProperty("loadtest.heap").getOrElse("1g"))
}

fun registerHelper(name: String, mainClassName: String, text: String) = tasks.register<JavaExec>(name) {
    group = "load test"
    description = text
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set(mainClassName)
    systemProperties(loadTestProperties.get())
    systemProperty("user.timezone", "UTC")
}

registerHelper("registerSites", "com.example.webanalytics.loadtest.RegisterSites",
    "Sets up a run (dataset.properties, sites.csv): registers sites via the Website API, or offline ids.")
registerHelper("oracle", "com.example.webanalytics.loadtest.Oracle",
    "Compares a run's accepted/submitted events with the exported stored events (after lag 0).")
registerHelper("goldenSmoke", "com.example.webanalytics.loadtest.GoldenSmoke",
    "End-to-end smoke on a running stack: docs/04 golden dataset through HAProxy, both formats, exact analytics.")
registerHelper("runSummary", "com.example.webanalytics.loadtest.RunSummary",
    "Steady-interval summary of a measured run (client, Prometheus, lag, docker stats, oracle) -> summary.md.")
registerHelper("resultsTable", "com.example.webanalytics.loadtest.ResultsTable",
    "docs/04 results table (+ medians of repetitions) from the summaries of -Ploadtest.runs=<ids|prefix*>.")
registerHelper("codecBenchmark", "com.example.webanalytics.loadtest.CodecBenchmark",
    "E3 supplement: single-thread JSON vs Protobuf encode / decode+validate micro-benchmark (no Docker).")
