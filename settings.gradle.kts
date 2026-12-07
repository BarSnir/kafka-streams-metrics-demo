// Lets Gradle download a JDK 21 for the toolchain if none is installed locally.
plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "kafka-streams-metrics-demo"

// Both apps live under apps/, the project paths stay :producer and :streams.
include("producer", "streams")
project(":producer").projectDir = file("apps/producer")
project(":streams").projectDir = file("apps/streams")
