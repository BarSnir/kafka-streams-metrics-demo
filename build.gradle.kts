// Shared config for the producer and streams modules.

// Reads KEY=VALUE lines from ./.env (written by scripts/generate-env.sh); empty if the file is missing.
val dotEnv: Map<String, String> = rootProject.file(".env").takeIf { it.exists() }
    ?.readLines()
    ?.map { it.trim() }
    ?.filter { it.isNotEmpty() && !it.startsWith("#") && it.contains("=") }
    ?.associate { it.substringBefore("=") to it.substringAfter("=") }
    ?: emptyMap()

subprojects {
    apply(plugin = "java")

    repositories {
        mavenCentral()
        maven("https://packages.confluent.io/maven/")
    }

    extensions.configure<JavaPluginExtension> {
        toolchain.languageVersion.set(JavaLanguageVersion.of(21))
        sourceSets.named("main") {
            // Avro schema is the single source of truth, read as a classpath resource.
            resources.srcDir(rootProject.file("schemas"))
        }
    }

    // The apps read their settings from environment variables; pass .env to `run`.
    tasks.withType<JavaExec>().configureEach {
        environment(dotEnv)
    }
}
