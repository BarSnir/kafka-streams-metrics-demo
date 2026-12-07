plugins {
    application
}

val confluentVersion: String by project
val slf4jVersion: String by project
val jmxExporterVersion: String by project

// Resolves the Prometheus JMX exporter agent jar (no manual download).
val jmxAgent: Configuration by configurations.creating

dependencies {
    implementation("org.apache.kafka:kafka-streams:$confluentVersion-ccs")
    // GenericAvroSerde for reading the Avro input topic
    implementation("io.confluent:kafka-streams-avro-serde:$confluentVersion")
    // The single SLF4J binding (simple console output)
    runtimeOnly("org.slf4j:slf4j-simple:$slf4jVersion")
    jmxAgent("io.prometheus.jmx:jmx_prometheus_javaagent:$jmxExporterVersion")
}

application {
    mainClass.set("demo.zoom.streams.App")
}

// Expose JMX metrics for Prometheus on :9404, only what jmx-exporter.yml allows.
tasks.named<JavaExec>("run") {
    jvmArgs("-javaagent:${jmxAgent.singleFile}=9404:${file("jmx-exporter.yml").path}")
}
