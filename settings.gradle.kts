pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        mavenCentral()
    }
}

rootProject.name = "web-analytics"

include(
    "event-contracts",
    "event-collector",
    "event-processor",
    "analytics-service",
    "load-tests",
)
