#!/usr/bin/env bash
# Removes everything: Prometheus + Grafana, Confluent Cloud infrastructure, generated files.
# Safe to run twice. Terraform asks for the two Cloud API inputs, or pass them as in setup.sh.
# Any extra arguments are forwarded to `terraform destroy`.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"

# 1. Local containers and their data
docker compose -f "$root/observability/docker-compose.yml" down -v

# 2. Confluent Cloud (a second run finds nothing to destroy)
terraform -chdir="$root/terraform" init -input=false
terraform -chdir="$root/terraform" destroy -auto-approve "$@"

# 3. Generated files (contain secrets)
rm -rf "$root/generated" "$root/.env"
echo "Everything removed."
