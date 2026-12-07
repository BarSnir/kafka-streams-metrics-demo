data "confluent_organization" "main" {}

# ---------- Service accounts ----------
resource "confluent_service_account" "manager" {
  display_name = "${var.name_prefix}-sa-manager"
  description  = "Terraform manages topics and schema with this account"
}
resource "confluent_service_account" "producer" {
  display_name = "${var.name_prefix}-sa-producer"
  description  = "Producer app"
}
resource "confluent_service_account" "streams" {
  display_name = "${var.name_prefix}-sa-streams"
  description  = "Kafka Streams app"
}
resource "confluent_service_account" "metrics_exporter" {
  display_name = "${var.name_prefix}-sa-metrics-exporter"
  description  = "Prometheus scraping the Metrics API"
}

# ---------- Role bindings ----------
locals {
  cluster_crn = confluent_kafka_cluster.main.rbac_crn
  sr_crn      = data.confluent_schema_registry_cluster.main.resource_name
}

# Infrastructure account only: needs to create topics, schemas and API keys.
resource "confluent_role_binding" "manager" {
  principal   = "User:${confluent_service_account.manager.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}

resource "confluent_role_binding" "producer_write_events" {
  principal   = "User:${confluent_service_account.producer.id}"
  role_name   = "DeveloperWrite"
  crn_pattern = "${local.cluster_crn}/kafka=${confluent_kafka_cluster.main.id}/topic=${local.events_topic}"
}
resource "confluent_role_binding" "producer_read_subject" {
  principal   = "User:${confluent_service_account.producer.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${local.sr_crn}/subject=${local.subject}"
}

resource "confluent_role_binding" "streams_read_events" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${local.cluster_crn}/kafka=${confluent_kafka_cluster.main.id}/topic=${local.events_topic}"
}
resource "confluent_role_binding" "streams_write_counts" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "DeveloperWrite"
  crn_pattern = "${local.cluster_crn}/kafka=${confluent_kafka_cluster.main.id}/topic=${local.counts_topic}"
}
# Streams internal topics (changelog) are prefixed with application.id.
resource "confluent_role_binding" "streams_internal_topics" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "ResourceOwner"
  crn_pattern = "${local.cluster_crn}/kafka=${confluent_kafka_cluster.main.id}/topic=${var.streams_application_id}-*"
}
# group id = application.id
resource "confluent_role_binding" "streams_group" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${local.cluster_crn}/kafka=${confluent_kafka_cluster.main.id}/group=${var.streams_application_id}"
}
resource "confluent_role_binding" "streams_read_subject" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${local.sr_crn}/subject=${local.subject}"
}
# The Streams app registers the output schema itself.
resource "confluent_role_binding" "streams_write_counts_subject" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "DeveloperWrite"
  crn_pattern = "${local.sr_crn}/subject=${local.counts_subject}"
}
resource "confluent_role_binding" "streams_read_counts_subject" {
  principal   = "User:${confluent_service_account.streams.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${local.sr_crn}/subject=${local.counts_subject}"
}

# Docs: MetricsViewer is granted at the organization level.
resource "confluent_role_binding" "metrics_exporter" {
  principal   = "User:${confluent_service_account.metrics_exporter.id}"
  role_name   = "MetricsViewer"
  crn_pattern = data.confluent_organization.main.resource_name
}

# ---------- API keys ----------
resource "confluent_api_key" "manager_kafka" {
  display_name = "${var.name_prefix}-manager-kafka"
  owner {
    id          = confluent_service_account.manager.id
    api_version = confluent_service_account.manager.api_version
    kind        = confluent_service_account.manager.kind
  }
  managed_resource {
    id          = confluent_kafka_cluster.main.id
    api_version = confluent_kafka_cluster.main.api_version
    kind        = confluent_kafka_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
  depends_on = [confluent_role_binding.manager]
}
resource "confluent_api_key" "manager_sr" {
  display_name = "${var.name_prefix}-manager-sr"
  owner {
    id          = confluent_service_account.manager.id
    api_version = confluent_service_account.manager.api_version
    kind        = confluent_service_account.manager.kind
  }
  managed_resource {
    id          = data.confluent_schema_registry_cluster.main.id
    api_version = data.confluent_schema_registry_cluster.main.api_version
    kind        = data.confluent_schema_registry_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
  depends_on = [confluent_role_binding.manager]
}

resource "confluent_api_key" "producer_kafka" {
  display_name = "${var.name_prefix}-producer-kafka"
  owner {
    id          = confluent_service_account.producer.id
    api_version = confluent_service_account.producer.api_version
    kind        = confluent_service_account.producer.kind
  }
  managed_resource {
    id          = confluent_kafka_cluster.main.id
    api_version = confluent_kafka_cluster.main.api_version
    kind        = confluent_kafka_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
}
resource "confluent_api_key" "producer_sr" {
  display_name = "${var.name_prefix}-producer-sr"
  owner {
    id          = confluent_service_account.producer.id
    api_version = confluent_service_account.producer.api_version
    kind        = confluent_service_account.producer.kind
  }
  managed_resource {
    id          = data.confluent_schema_registry_cluster.main.id
    api_version = data.confluent_schema_registry_cluster.main.api_version
    kind        = data.confluent_schema_registry_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
}

resource "confluent_api_key" "streams_kafka" {
  display_name = "${var.name_prefix}-streams-kafka"
  owner {
    id          = confluent_service_account.streams.id
    api_version = confluent_service_account.streams.api_version
    kind        = confluent_service_account.streams.kind
  }
  managed_resource {
    id          = confluent_kafka_cluster.main.id
    api_version = confluent_kafka_cluster.main.api_version
    kind        = confluent_kafka_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
}
resource "confluent_api_key" "streams_sr" {
  display_name = "${var.name_prefix}-streams-sr"
  owner {
    id          = confluent_service_account.streams.id
    api_version = confluent_service_account.streams.api_version
    kind        = confluent_service_account.streams.kind
  }
  managed_resource {
    id          = data.confluent_schema_registry_cluster.main.id
    api_version = data.confluent_schema_registry_cluster.main.api_version
    kind        = data.confluent_schema_registry_cluster.main.kind
    environment {
      id = confluent_environment.main.id
    }
  }
}

# Cloud API key (no managed_resource) for the Metrics API.
resource "confluent_api_key" "metrics_exporter" {
  display_name = "${var.name_prefix}-metrics-exporter"
  owner {
    id          = confluent_service_account.metrics_exporter.id
    api_version = confluent_service_account.metrics_exporter.api_version
    kind        = confluent_service_account.metrics_exporter.kind
  }
  depends_on = [confluent_role_binding.metrics_exporter]
}
