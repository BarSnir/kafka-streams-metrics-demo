#!/usr/bin/env bash
# Creates everything: Confluent Cloud infrastructure (Terraform), .env, Prometheus + Grafana.
# The Cloud API key and secret are Terraform inputs (confluent_cloud_api_key, confluent_cloud_api_secret).
# Terraform asks for them, or pass them: scripts/setup.sh -var confluent_cloud_api_key=... -var confluent_cloud_api_secret=...
# Any extra arguments are forwarded to `terraform apply`.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"

# 1. Check tools
for tool in terraform docker java; do
  command -v "$tool" >/dev/null || { echo "Missing tool: $tool" >&2; exit 1; }
done

# 2. Infrastructure (Terraform prompts for the two inputs unless they are passed)
terraform -chdir="$root/terraform" init
terraform -chdir="$root/terraform" apply -auto-approve "$@"

# 3. .env for the producer and the Streams app
"$root/scripts/generate-env.sh"

# 4. Prometheus + Grafana
docker compose -f "$root/observability/docker-compose.yml" up -d

cat <<MSG

Ready.
  Grafana:    http://localhost:3000/d/kafka-streams  (admin / admin)
  Prometheus: http://localhost:9090

Next, in two separate terminals:
  ./gradlew :producer:run
  ./gradlew :streams:run
MSG
