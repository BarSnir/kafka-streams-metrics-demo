# Kafka Streams metrics demo on Confluent Cloud

A Kafka Streams app counts **distinct users per Zoom call per 1-minute window** with a RocksDB state store. One Grafana dashboard shows its metrics from two places: the **Confluent Cloud Metrics API** (`io.confluent.kafka.streams/*`) and **ten JMX metrics** that the Metrics API does not have.

A formatted step-by-step guide is in [instructions.html](instructions.html). Open it in a browser.

```
 producer ──Avro──▶ [zoom.participant.events, 1 partition]
                                   │
                                   ▼
                    Kafka Streams app (RocksDB, 1-min tumbling window)
                                   │
                                   ▼
        [zoom.call.participant.counts, 1 partition]  (String key, Avro value)

 Confluent Cloud Metrics API ──Prometheus export──▶ Prometheus ──▶ Grafana
 Kafka Streams JMX ──jmx_prometheus_javaagent :9404──▶ Prometheus ──▶ Grafana
```

Producer (`apps/producer`), Streams app (`apps/streams`), Prometheus and Grafana run locally. Kafka, Schema Registry and the Metrics API are in Confluent Cloud.

## Prerequisites

- Confluent Cloud account and a **Cloud API key** (resource management key) for Terraform
- Terraform, Docker, Java 21 (Gradle downloads a JDK 21 by itself if none is installed)

## Quick start

```bash
# 1. Infrastructure + .env + Prometheus + Grafana.
#    Terraform asks for the inputs confluent_cloud_api_key and confluent_cloud_api_secret.
scripts/setup.sh

# or pass the inputs directly
scripts/setup.sh -var confluent_cloud_api_key="<key>" -var confluent_cloud_api_secret="<secret>"

# 2. In two separate terminals
./gradlew :producer:run
./gradlew :streams:run

# 3. Open Grafana (admin / admin)
open http://localhost:3000/d/kafka-streams
```

JMX data appears in the dashboard immediately. Confluent Cloud data appears after a few minutes.

## Cost warning

The Kafka cluster is billed while it exists. When you are done:

```bash
scripts/teardown.sh
```

It stops the containers, destroys the Confluent Cloud resources and deletes `generated/` and `.env`. It is safe to run twice.

## What setup.sh does

| Step | What happens |
|---|---|
| Terraform | `terraform init` and `apply` in `terraform/` |
| `.env` | Automatic step: `setup.sh` runs `scripts/generate-env.sh`, which writes connection settings and client credentials (git-ignored, mode 600). You do not run it yourself. |
| Observability | `docker compose -f observability/docker-compose.yml up -d` |

The Cloud API key and secret are Terraform inputs (`confluent_cloud_api_key`, `confluent_cloud_api_secret`, no defaults). Extra arguments to `setup.sh` and `teardown.sh` are passed on to Terraform, so `-var` works.

### Terraform inputs

| Input | Default | Note |
|---|---|---|
| `confluent_cloud_api_key`, `confluent_cloud_api_secret` | none | Required, sensitive |
| `cloud` | `AWS` | |
| `region` | `us-east-1` | |
| `name_prefix` | `bsnir-zoom-demo` | Must start with `bsnir-`. Names: `<prefix>-env`, `<prefix>-cluster` |
| `streams_application_id` | `zoom-call-aggregator-v2` | Streams `application.id`, internal topic prefix, group role bindings |

### `.env` variables

| Variable | Used by |
|---|---|
| `BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL` | producer, Streams |
| `PRODUCER_KAFKA_API_KEY` / `_SECRET`, `PRODUCER_SR_API_KEY` / `_SECRET` | producer |
| `STREAMS_APPLICATION_ID` | Streams |
| `STREAMS_KAFKA_API_KEY` / `_SECRET`, `STREAMS_SR_API_KEY` / `_SECRET` | Streams |

Gradle passes `.env` to `:producer:run` and `:streams:run` as environment variables.

## Service accounts and role bindings

Each application has its own service account with only the roles it needs.

| Service account | Role | Resource |
|---|---|---|
| `sa-manager` | `EnvironmentAdmin` | The environment. For Terraform only: it creates topics, the schema and API keys. The apps never use it. |
| `sa-producer` | `DeveloperWrite` | Topic `zoom.participant.events` |
| `sa-producer` | `DeveloperRead` | Schema Registry subject `zoom.participant.events-value` |
| `sa-streams` | `DeveloperRead` | Topic `zoom.participant.events` |
| `sa-streams` | `DeveloperWrite` | Topic `zoom.call.participant.counts` |
| `sa-streams` | `ResourceOwner` | Topics with prefix `<application.id>-` (changelog and suppress topics) |
| `sa-streams` | `DeveloperRead` | Consumer group `<application.id>` |
| `sa-streams` | `DeveloperRead` | Subject `zoom.participant.events-value` |
| `sa-streams` | `DeveloperWrite`, `DeveloperRead` | Subject `zoom.call.participant.counts-value` (the app registers this schema itself) |
| `sa-metrics-exporter` | `MetricsViewer` | The organization. It owns the Cloud API key that Prometheus uses. |

Client telemetry push (which feeds the Metrics API) needed no extra permission for `sa-streams`.

## The Streams app

- **Input:** Avro `ZoomParticipantEvent` (`zoom_call_id`, `user_id`) from `zoom.participant.events`. The consumer starts from the **latest** offsets when the group has no committed offsets.
- **Output:** one final result per call when each 1-minute window closes (grace 10 s), so about once a minute, to `zoom.call.participant.counts`.
  - Key: `<zoom_call_id>@<window_start_ms>`
  - Value (Avro, `schemas/zoom_call_participant_count.avsc`): `zoom_call_id`, `user_count`, `window_start` and `window_end` (for example `2026-12-07 14:35:00 UTC`)
- **Schema:** the app registers the output schema itself (`auto.register.schemas=true`). New fields need a `default`, otherwise Schema Registry rejects them as incompatible.
- **State:** a persistent (RocksDB) window store, retention 1 hour.

### Rebalance protocol

`group.protocol=streams` (Streams Rebalance Protocol, KIP-1071) is the default and **works on Confluent Cloud**. This was tested: the app reaches `RUNNING` and the Metrics API shows its metrics. Set `GROUP_PROTOCOL=classic` to fall back.

With this protocol the broker keeps the first topology of a group. If you change the topology you need a new `streams_application_id` (see Troubleshooting).

### Other settings

- `metrics.recording.level` is `DEBUG` (needed for `put-latency-avg`). Override with `METRICS_RECORDING_LEVEL`.
- Producer variables: `RATE_PER_SEC` (50), `CALL_POOL_SIZE` (100), `USER_POOL_SIZE` (1000).
- To log every output record: `JAVA_TOOL_OPTIONS=-Dorg.slf4j.simpleLogger.log.demo.zoom.streams.App=debug ./gradlew :streams:run`

## How to read the dashboard

Open http://localhost:3000/d/kafka-streams. There are two rows, and each can be collapsed.

**Confluent Cloud Metrics API** (names `confluent_kafka_streams_*`): client state, thread state, recording level, thread time breakdown, records processed, node end-to-end latency, state store keys, RocksDB memory. This data arrives a few minutes late, because Confluent Cloud collects the client metrics, aggregates them and only then exposes them. All of these metrics are in the Prometheus export by default.

**Kafka Streams JMX (not in the Metrics API)** (names `kafka_streams_*`): read directly from the app by the Prometheus JMX exporter on `localhost:9404`, with no delay. `apps/streams/jmx-exporter.yml` allows only these ten metrics:

| # | Metric | Panel |
|---|---|---|
| 1 | `alive-stream-threads` | Alive stream threads |
| 2 | `failed-stream-threads` | Failed stream threads |
| 3 | `process-latency-avg` | Thread latencies |
| 4 | `commit-latency-avg` | Thread latencies |
| 5 | `poll-latency-avg` | Thread latencies |
| 6 | `blocked-time-ns-total` | Time blocked on Kafka clients (`rate`) |
| 7 | `dropped-records-rate` | Dropped records (late, after grace) |
| 8 | `active-buffer-count` | Buffered records |
| 9 | `cache-size-bytes-total` | Record cache size |
| 10 | `put-latency-avg` | RocksDB put latency |

State values are the enum ordinals of the pinned Kafka Streams version, read from its jar.

- Client: `0 CREATED, 1 REBALANCING, 2 RUNNING, 3 PENDING_SHUTDOWN, 4 NOT_RUNNING, 5 PENDING_ERROR, 6 ERROR`
- Thread: `0 CREATED, 1 STARTING, 2 PARTITIONS_REVOKED, 3 PARTITIONS_ASSIGNED, 4 RUNNING, 5 PENDING_SHUTDOWN, 6 DEAD`

The dashboard is the file `observability/grafana/dashboards/kafka-streams.json`, mounted into Grafana. Changes made in the UI are not saved to that file.

### Known differences from the original plan

- `input-buffer-bytes-total` is not exposed by this Kafka Streams version, so metric 8 is `active-buffer-count`.
- `num_keys` has no samples with RocksDB (Confluent documents it for in-memory stores). The panel also shows `estimate_num_keys`.
- Block cache is shown in bytes only, because the Metrics API has no cache capacity metric to compute a percentage.
- Metrics 7, 8 and 9 are task-level. A duplicate series with `thread_id="main"` is filtered out.

## Troubleshooting

**Confluent Cloud panels are empty.**
Wait 5 to 10 minutes first. Then check that the Streams app is running and that nothing sets `enable.metrics.push=false`. Client metrics push needs a modern client (Kafka 4.0 or later). Open `http://localhost:9090/targets`: `confluent-cloud` must be UP.

**Prometheus target `kafka-streams-jmx` is down.**
Start `./gradlew :streams:run` first, because the agent lives in that process. If it still fails, check that the container can resolve `host.docker.internal` (the compose file maps it to the host gateway, so it also works on Linux) and that nothing else uses port 9404.

**Authorization errors right after `setup.sh`.**
Role bindings take a short time to propagate. Wait a minute and start the app again.

**Streams fails with `Topology updates are not supported yet`.**
With `group.protocol=streams` the broker keeps the first topology of a group. Bump `streams_application_id` (for example to `zoom-call-aggregator-v3`), run `terraform apply`, then run `scripts/setup.sh` again (it regenerates `.env`). Or delete the group in Confluent Cloud.

**Schema Registry rejects the output schema (409 or 403).**
409: a new field has no `default`, or an existing field changed type. 403: the `sa-streams` role bindings on the subject are missing, run `terraform apply`.

**`scripts/generate-env.sh` says "Output not found".**
Run `terraform apply` first.

**Gradle: "Cannot find a Java installation".**
Gradle downloads JDK 21 on the first run, so it needs internet access.
