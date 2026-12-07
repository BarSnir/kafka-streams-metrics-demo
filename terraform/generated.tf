locals {
  generated_dir = "${path.module}/../generated"
}

resource "local_sensitive_file" "prometheus_yml" {
  filename = "${local.generated_dir}/prometheus.yml"
  content = templatefile("${path.module}/../observability/prometheus.yml.tftpl", {
    kafka_cluster_id = confluent_kafka_cluster.main.id
    api_key          = confluent_api_key.metrics_exporter.id
    api_secret       = confluent_api_key.metrics_exporter.secret
  })
}
