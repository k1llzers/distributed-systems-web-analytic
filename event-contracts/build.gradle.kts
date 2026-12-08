// Shared wire contracts only: .proto, generated classes, JSON DTOs, pure validation/serialization.
// Must not depend on any service module, Spring, Kafka or a database.
plugins {
    `java-library`
    alias(libs.plugins.protobuf)
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api(libs.protobuf.java)
    implementation(libs.jackson.databind)

    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.platform.launcher)
}

protobuf {
    protoc {
        artifact = libs.protoc.get().toString()
    }
}
