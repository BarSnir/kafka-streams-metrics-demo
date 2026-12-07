output "kafka_cluster_id" {
  value = confluent_kafka_cluster.main.id
}

output "bootstrap_endpoint" {
  value = confluent_kafka_cluster.main.bootstrap_endpoint
}

output "schema_registry_endpoint" {
  value = data.confluent_schema_registry_cluster.main.rest_endpoint
}

# Client credentials, consumed by scripts/generate-env.sh (terraform output -raw).
output "producer_kafka_api_key" {
  value = confluent_api_key.producer_kafka.id
}

output "producer_kafka_api_secret" {
  value     = confluent_api_key.producer_kafka.secret
  sensitive = true
}

output "producer_sr_api_key" {
  value = confluent_api_key.producer_sr.id
}

output "producer_sr_api_secret" {
  value     = confluent_api_key.producer_sr.secret
  sensitive = true
}

output "streams_kafka_api_key" {
  value = confluent_api_key.streams_kafka.id
}

output "streams_kafka_api_secret" {
  value     = confluent_api_key.streams_kafka.secret
  sensitive = true
}

output "streams_sr_api_key" {
  value = confluent_api_key.streams_sr.id
}

output "streams_sr_api_secret" {
  value     = confluent_api_key.streams_sr.secret
  sensitive = true
}

output "streams_application_id" {
  value = var.streams_application_id
}
