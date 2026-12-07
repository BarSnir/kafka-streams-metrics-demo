locals {
  events_topic = "zoom.participant.events"
  counts_topic = "zoom.call.participant.counts"
  subject      = "${local.events_topic}-value"
  # Registered by the Streams app (auto.register.schemas=true), not by Terraform.
  counts_subject = "${local.counts_topic}-value"
}

resource "confluent_environment" "main" {
  display_name = "${var.name_prefix}-env"
  stream_governance {
    package = "ESSENTIALS"
  }
}

resource "confluent_kafka_cluster" "main" {
  display_name = "${var.name_prefix}-cluster"
  availability = "SINGLE_ZONE"
  cloud        = var.cloud
  region       = var.region
  standard {}
  environment {
    id = confluent_environment.main.id
  }
}

data "confluent_schema_registry_cluster" "main" {
  environment {
    id = confluent_environment.main.id
  }
  depends_on = [confluent_kafka_cluster.main]
}

resource "confluent_kafka_topic" "events" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = local.events_topic
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  config = {
    "retention.ms" = "86400000" # 1 day
  }
  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
  depends_on = [confluent_role_binding.manager]
}

resource "confluent_kafka_topic" "counts" {
  kafka_cluster {
    id = confluent_kafka_cluster.main.id
  }
  topic_name       = local.counts_topic
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.main.rest_endpoint
  config = {
    "retention.ms" = "86400000" # 1 day
  }
  credentials {
    key    = confluent_api_key.manager_kafka.id
    secret = confluent_api_key.manager_kafka.secret
  }
  depends_on = [confluent_role_binding.manager]
}

resource "confluent_schema" "events" {
  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.main.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.main.rest_endpoint
  subject_name  = local.subject
  format        = "AVRO"
  schema        = file("${path.module}/../schemas/zoom_participant_event.avsc")
  hard_delete   = true
  credentials {
    key    = confluent_api_key.manager_sr.id
    secret = confluent_api_key.manager_sr.secret
  }
  depends_on = [confluent_role_binding.manager]
}
