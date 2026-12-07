plugins {
    application
}

val confluentVersion: String by project
val slf4jVersion: String by project

dependencies {
    implementation("org.apache.kafka:kafka-clients:$confluentVersion-ccs")
    // Avro serializer for GenericRecord + Schema Registry client
    implementation("io.confluent:kafka-avro-serializer:$confluentVersion")
    // The single SLF4J binding (simple console output)
    runtimeOnly("org.slf4j:slf4j-simple:$slf4jVersion")
}

application {
    mainClass.set("demo.zoom.producer.Producer")
}
