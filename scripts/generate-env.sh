#!/usr/bin/env bash
# Writes ./.env (git-ignored) from the Terraform outputs: bootstrap servers, Schema Registry URL,
# and the Kafka + Schema Registry API key/secret of the producer and the Streams app.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

# Each variable: ENV_NAME=terraform_output_name. A failing `terraform output` aborts the script
# before .env is touched (assignments, unlike command substitutions inside a heredoc, honor set -e).
emit() {
  local value
  value="$(terraform -chdir="$root/terraform" output -raw "$2")"
  echo "$1=${value#SASL_SSL://}" >> "$tmp"
}

emit BOOTSTRAP_SERVERS bootstrap_endpoint
emit SCHEMA_REGISTRY_URL schema_registry_endpoint
emit PRODUCER_KAFKA_API_KEY producer_kafka_api_key
emit PRODUCER_KAFKA_API_SECRET producer_kafka_api_secret
emit PRODUCER_SR_API_KEY producer_sr_api_key
emit PRODUCER_SR_API_SECRET producer_sr_api_secret
emit STREAMS_APPLICATION_ID streams_application_id
emit STREAMS_KAFKA_API_KEY streams_kafka_api_key
emit STREAMS_KAFKA_API_SECRET streams_kafka_api_secret
emit STREAMS_SR_API_KEY streams_sr_api_key
emit STREAMS_SR_API_SECRET streams_sr_api_secret

chmod 600 "$tmp"
mv "$tmp" "$root/.env"
echo "Wrote $root/.env"
