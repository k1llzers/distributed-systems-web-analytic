import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension

plugins {
    alias(libs.plugins.kotlin.jvm) apply false
    alias(libs.plugins.kotlin.spring) apply false
    alias(libs.plugins.spring.boot) apply false
    alias(libs.plugins.protobuf) apply false
    alias(libs.plugins.gatling) apply false
}

allprojects {
    group = "com.example.webanalytics"
    version = "0.1.0-SNAPSHOT"
}

subprojects {
    plugins.withId("org.jetbrains.kotlin.jvm") {
        extensions.configure<KotlinJvmProjectExtension> {
            jvmToolchain(21)
            compilerOptions {
                freeCompilerArgs.add("-Xjsr305=strict")
            }
        }
    }

    plugins.withType<JavaPlugin> {
        extensions.configure<JavaPluginExtension> {
            toolchain.languageVersion.set(JavaLanguageVersion.of(21))
        }
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(21)
    }

    tasks.withType<Test>().configureEach {
        systemProperty("user.timezone", "UTC")
        // Integration tests use files outside the module (e.g. infra/kafka/create-topic.sh).
        systemProperty("webanalytics.repoRoot", rootDir.absolutePath)
    }

    // Unit tests (`test`) must not need Docker. Tests that use real Kafka, ClickHouse or
    // PostgreSQL (Testcontainers) are tagged "integration" and run via `integrationTest`.
    plugins.withType<JavaPlugin> {
        val test = tasks.named<Test>("test") {
            useJUnitPlatform { excludeTags("integration") }
        }
        tasks.register<Test>("integrationTest") {
            description = "Runs tests tagged 'integration' (requires Docker)."
            group = "verification"
            testClassesDirs = test.get().testClassesDirs
            classpath = test.get().classpath
            useJUnitPlatform { includeTags("integration") }
            shouldRunAfter(test)
        }
    }
}
