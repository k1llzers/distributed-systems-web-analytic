// Gatling Java DSL simulations (src/gatling/java) and the oracle runner.
// Run: ./gradlew :load-tests:gatlingRun --simulation <fully.qualified.SimulationClass>
plugins {
    java
    alias(libs.plugins.gatling)
}

dependencies {
    gatlingImplementation(platform(libs.spring.boot.bom))
    gatlingImplementation(project(":event-contracts"))
}
