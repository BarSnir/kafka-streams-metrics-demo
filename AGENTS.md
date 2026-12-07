# AGENTS.md — Kafka Streams metrics demo on Confluent Cloud

Instructions for a coding agent building this repository. Read the whole file before writing code.
Build in the phases listed in section 12 and stop to report after each phase.

## 1. Goal

A small, self-contained demo that shows **Kafka Streams metrics in two places**:

1. Metrics that Confluent Cloud exposes for Kafka Streams in its Metrics API (`io.confluent.kafka.streams/*`), exported in Prometheus format.
2. Ten critical Kafka Streams JMX metrics that are **not** in the Metrics API, scraped from the app itself.

Both are shown in one Grafana dashboard, in two clearly separated sections (rows).

The business scenario is only a vehicle: count **distinct users per Zoom call per 1-minute window**, using a stateful aggregation so that RocksDB is really used.

## 2. Ground rules

- **Keep it simple.** Fewest files, fewest dependencies, no frameworks (no Spring, no Quarkus, no Micrometer unless a section below says so). No helper scripts beyond those listed in section 10. No addons that are not required.
- Java 21, Gradle (wrapper committed, `./gradlew`), Kotlin DSL (`*.gradle.kts`).
- Infrastructure only through Terraform. No clicking in the Confluent console, no `confluent` CLI steps in the setup flow.
- One service account per application, each with only the role bindings it needs (section 6).
- No secrets in git. Everything generated that contains a secret goes to `generated/` which is git-ignored.
- Do not invent metric names, config keys, resource arguments or role names. If something below says **VERIFY**, check the official docs or the real endpoint output and write down what you found in the README. If you could not verify something, say so in your report instead of guessing.
- Never claim that something works unless you ran it. If you cannot run it (no Confluent account, no Docker in your sandbox), say exactly which checks were skipped. `terraform validate`, `./gradlew build` and `docker compose config` should always be run.

## 3. Architecture

```
 producer app ──Avro──▶ [zoom.participant.events, 1 partition]
                                     │
                                     ▼
                       Kafka Streams app (RocksDB, 1-min tumbling window)
                                     │
                                     ▼
              [zoom.call.participant.counts, 1 partition]  (String key, Long value)

 Confluent Cloud Metrics API ──export (Prometheus format)──▶ Prometheus ──▶ Grafana
 Kafka Streams app JMX ──jmx_prometheus_javaagent :9404──▶ Prometheus ──▶ Grafana
```

Producer, Streams app, Prometheus and Grafana run **locally** (Gradle + Docker Compose). Only Kafka, Schema Registry and the Metrics API are in Confluent Cloud.

## 4. Repository layout

Keep exactly this shape unless there is a strong reason.

```
.
├── AGENTS.md
├── README.md
├── settings.gradle.kts
├── build.gradle.kts               # shared config only
├── gradlew, gradlew.bat, gradle/
├── schemas/
│   └── zoom_participant_event.avsc
├── producer/
│   ├── build.gradle.kts
│   └── src/main/java/...
├── streams/
│   ├── build.gradle.kts
│   ├── jmx-exporter.yml
│   └── src/main/java/...
├── terraform/
│   ├── versions.tf
│   ├── inputs.tf
│   ├── main.tf                    # env, cluster, topics, schema
│   ├── iam.tf                     # service accounts, API keys, role bindings
│   ├── outputs.tf
│   └── generated.tf               # local_sensitive_file resources (see 6.4)
├── observability/
│   ├── docker-compose.yml         # prometheus + grafana only
│   ├── prometheus.yml.tftpl       # rendered by Terraform into generated/
│   └── grafana/
│       ├── provisioning/datasources/prometheus.yml
│       ├── provisioning/dashboards/dashboards.yml
│       └── dashboards/kafka-streams.json
├── scripts/
│   ├── setup.sh
│   ├── teardown.sh
│   ├── run-producer.sh
│   └── run-streams.sh
├── generated/                     # git-ignored: *.properties, prometheus.yml
└── .gitignore                     # generated/, .terraform/, *.tfstate*, build/, .gradle/
```

## 5. Data contract

### 5.1 Topics (created by Terraform)

| Topic | Partitions | Key | Value |
|---|---|---|---|
| `zoom.participant.events` | **1** | String = `zoom_call_id` | Avro (5.2) |
| `zoom.call.participant.counts` | **1** | String = `<zoom_call_id>@<window_start_epoch_ms>` | Long = distinct user count |

Short retention is fine (for example 1 day). Streams internal topics (changelog) are created by the Streams app and inherit 1 partition.

### 5.2 Avro schema (`schemas/zoom_participant_event.avsc`)

Two fields only, both strings:

```json
{
  "type": "record",
  "name": "ZoomParticipantEvent",
  "namespace": "demo.zoom",
  "fields": [
    {"name": "zoom_call_id", "type": "string"},
    {"name": "user_id", "type": "string"}
  ]
}
```

This single file is the source of truth. Terraform registers it (subject `zoom.participant.events-value`), the producer and Streams app read it as a classpath resource (add `../schemas` as a resource dir in each module). **No Avro Gradle plugin and no generated classes**: use `GenericRecord` everywhere.

## 6. Terraform (Confluent Cloud)

### 6.1 Providers and auth

- Providers: `confluentinc/confluent` and `hashicorp/local`. Pin versions (look up current stable versions).
- The human running Terraform provides a bootstrap Cloud API key through `CONFLUENT_CLOUD_API_KEY` and `CONFLUENT_CLOUD_API_SECRET`. Document this in the README. Terraform must never write these to disk.
- Variables with defaults: `cloud` (`AWS`), `region` (`us-east-1`), `name_prefix` (`zoom-demo`).

### 6.2 Resources

- `confluent_environment` with `stream_governance { package = "ESSENTIALS" }` (Schema Registry is required).
- `confluent_kafka_cluster`: **Basic**, single zone.
- Schema Registry cluster via the matching data source (`confluent_schema_registry_cluster`). **VERIFY** the current arguments.
- Topics from 5.1 with `confluent_kafka_topic`.
- Schema with `confluent_schema` (format `AVRO`, `hard_delete = true` so destroy is clean).
- Handle role-binding propagation delay only if apply is actually flaky, then with the smallest possible `time_sleep`. Do not add it by default.

### 6.3 Service accounts, API keys, role bindings

Four service accounts. API keys are owned by the matching service account.

| Service account | API keys | Purpose |
|---|---|---|
| `sa-manager` | Kafka cluster key + Schema Registry key | Terraform itself manages topics and schema through these keys |
| `sa-producer` | Kafka cluster key + Schema Registry key | Producer app |
| `sa-streams` | Kafka cluster key + Schema Registry key | Streams app |
| `sa-metrics-exporter` | **Cloud API key** (no `managed_resource`) | Prometheus scraping the Metrics API |

Role bindings (**VERIFY** every role name and CRN pattern against the provider docs):

| Service account | Role | Resource |
|---|---|---|
| `sa-manager` | `EnvironmentAdmin` | the environment (infrastructure account only, explain this in the README) |
| `sa-producer` | `DeveloperWrite` | topic `zoom.participant.events` |
| `sa-producer` | `DeveloperRead` | Schema Registry subject `zoom.participant.events-value` |
| `sa-streams` | `DeveloperRead` | topic `zoom.participant.events` |
| `sa-streams` | `DeveloperWrite` | topic `zoom.call.participant.counts` |
| `sa-streams` | `ResourceOwner` | topics with **prefix** `zoom-call-aggregator-` (Streams internal topics, prefix = `application.id`) |
| `sa-streams` | `DeveloperRead` | group `zoom-call-aggregator` (group id = `application.id`) |
| `sa-streams` | `DeveloperRead` | Schema Registry subject `zoom.participant.events-value` |
| `sa-metrics-exporter` | `MetricsViewer` | organization or environment, whichever the provider supports for this role |

Also **VERIFY**: whether client telemetry push (KIP-714 / KIP-1076, used to send Streams metrics to Confluent Cloud) needs any extra permission for `sa-streams`. If it does, add it and note it in the README.

### 6.4 Generated files

Use `local_sensitive_file` to write into `generated/`:

- `producer.properties`: bootstrap servers, `SASL_SSL`/`PLAIN` with the producer key, Schema Registry URL and credentials.
- `streams.properties`: same for the Streams app, with the Streams service account keys.
- `prometheus.yml`: rendered from `observability/prometheus.yml.tftpl` with the cluster id and the exporter's Cloud API key as basic auth.

Do not use `.env` files, do not echo secrets in outputs without `sensitive = true`.

## 7. Producer app (`producer/`)

- Sends Avro `ZoomParticipantEvent` to `zoom.participant.events` using `KafkaAvroSerializer` and a `String` key (= `zoom_call_id`).
- Serializer settings: `auto.register.schemas=false`, `use.latest.version=true` (Terraform owns the schema). **VERIFY** the Schema Registry auth property names for the Confluent serializer version you pin.
- **Rate: 50 messages per second on average**, configurable (`RATE_PER_SEC`, default 50).
- **Burst logic**: repeat forever: pick a `zoom_call_id` at random from a pool, pick `n` uniformly from 1..7, send `n` messages with that same `zoom_call_id`, each with a `user_id` chosen at random from a user pool. Then pick the next call. The overall rate must stay at about 50/s.
- Pools, configurable by environment variable: `CALL_POOL_SIZE` (default 100, ids like `call-0001`), `USER_POOL_SIZE` (default 1000, ids like `user-0001`; **no commas in ids**, see 8.2). Because users repeat inside a call, the distinct count differs from the message count, which is the point of the demo.
- Implementation: simple loop with a monotonic clock for pacing. No rate limiting library.
- `acks=all`, idempotence on (default), clean shutdown hook that flushes and closes. Log a one-line throughput summary every 10 seconds.

## 8. Kafka Streams app (`streams/`)

### 8.1 Versions

- Kafka Streams **4.2 or newer** (required by 8.5; client telemetry for Streams also needs a modern client, Confluent states above 4.0). Use the matching `io.confluent:kafka-streams-avro-serde` from `https://packages.confluent.io/maven/`. Look up the latest compatible versions and pin them in one place.

### 8.2 Topology

```
stream(zoom.participant.events, Consumed.with(String, GenericAvroSerde))
  .groupByKey()                               // key is already zoom_call_id, no repartition topic
  .windowedBy(TimeWindows.ofSizeAndGrace(1 min, 10 s))
  .aggregate(
      initializer: ""                         // comma-joined distinct user ids
      aggregator: add user_id if not present,
      Materialized: persistent (RocksDB) window store, key String, value String, retention 1 hour
  )
  .toStream()
  .map( (windowedKey, set) -> KeyValue("<callId>@<windowStartMs>", distinctCount) )
  .to(zoom.call.participant.counts, Produced.with(String, Long))
```

Rules:

- The state store **must be RocksDB-backed** (the default persistent window store). Do not use in-memory stores. This is what makes the `block_cache_usage`, `size_all_mem_tables_bytes`, `estimate_num_keys` and `num_keys` metrics meaningful.
- Aggregate value is a plain comma-joined `String` with `Serdes.String()`. This avoids a custom serde and keeps internal topics out of Schema Registry (so `sa-streams` needs no extra subject permissions).
- Do not use `suppress`; one output record per update is fine for a demo.
- Retention must be at least window size plus grace. 1 hour is enough and keeps state bounded.

### 8.3 Config (loaded from `generated/streams.properties`, plus code defaults)

- `application.id=zoom-call-aggregator` (the Terraform prefix and group role bindings depend on this exact value; keep them in sync from one place).
- `num.stream.threads=1` (one partition means one task).
- `replication.factor=3` for internal topics (Confluent Cloud requirement; **VERIFY**).
- Do not set `enable.metrics.push=false` anywhere. Client metrics push to Confluent Cloud must stay on, otherwise the `io.confluent.kafka.streams/*` metrics will not appear.
- `metrics.recording.level`: keep `INFO` unless one of the ten JMX metrics in 9.3 requires `DEBUG`; if so set `DEBUG` and write that down in the README.
- Print the topology description and the effective rebalance protocol at startup. Shutdown hook calls `streams.close()`.

### 8.4 JMX to Prometheus

- Use the Prometheus **JMX exporter Java agent** (`io.prometheus.jmx:jmx_prometheus_javaagent`), resolved by a Gradle configuration (no manual download, no script). The `streams` module's `run` task adds `-javaagent:<resolved jar>=9404:streams/jmx-exporter.yml`.
- `streams/jmx-exporter.yml` is an allowlist containing only the ten metrics in 9.3, with `thread-id`, `task-id`, `client-id` turned into labels, and metric names that start with `kafka_streams_`. Do not export everything.

### 8.5 New rebalance protocol (requirement from the user)

The user asked for "the new consumer protocol". For Kafka Streams this is **not** `group.protocol=consumer` (KIP-848 is for plain consumers; Streams needs its own task assignment). The Streams equivalent is the **Streams Rebalance Protocol (KIP-1071)**, enabled with `group.protocol=streams`.

- Make it configurable through one property with default `streams`.
- Requirements from the docs you should respect: client and brokers on Kafka 4.2 or later; `session.timeout.ms`, `heartbeat.interval.ms` and `num.standby.replicas` become group-level settings and are ignored on the client; a custom main consumer cannot be supplied; static membership and online migration from classic are not supported.
- **VERIFY (blocking):** whether Confluent Cloud currently supports `group.protocol=streams`. The docs found so far are for Confluent Platform and Apache Kafka, not for Confluent Cloud. Test it for real. If Confluent Cloud rejects it, **do not silently fall back**: keep `streams` as default, document the failure and the `classic` fallback in the README, and tell the user clearly in your report.
- **VERIFY:** that Streams client metrics push (KIP-1076) and the `io.confluent.kafka.streams/*` metrics still work under `group.protocol=streams`, and which group type shows up in the Confluent Cloud UI.
- Update the `sa-streams` group role binding if streams groups need different permissions.

## 9. Observability

### 9.1 Prometheus and Grafana (Docker Compose)

- `observability/docker-compose.yml` has exactly two services: `prometheus` and `grafana`, with pinned image tags.
- Prometheus mounts `generated/prometheus.yml`. Two scrape jobs:
  1. `confluent-cloud`: `scheme: https`, `metrics_path: /v2/metrics/cloud/export`, target `api.telemetry.confluent.cloud`, query param `resource.kafka.id=<cluster id>`, `basic_auth` with the exporter's Cloud API key and secret, `scrape_interval: 60s`, `scrape_timeout: 30s`, `honor_timestamps: true`. **VERIFY** against the current Confluent Cloud Prometheus export docs, in particular whether the Streams metrics are included by default or must be requested with a `metric` parameter.
  2. `kafka-streams-jmx`: target `host.docker.internal:9404`. Add `extra_hosts: ["host.docker.internal:host-gateway"]` to the Prometheus service so it also works on Linux.
- Grafana: provisioned datasource (fixed uid `prometheus`) and provisioned dashboard from `grafana/dashboards/kafka-streams.json`. Local demo only: admin password through an environment variable with a documented default.

### 9.2 Section A of the dashboard: "Confluent Cloud Metrics API"

Built from these metrics (all gauges, labels `kafka_id`, `kafka_name` plus the labels shown). **VERIFY** the Prometheus names by scraping the real export endpoint (expected shape: `confluent_kafka_streams_<metric>`), and write the real names into the dashboard.

| Panel | Metrics | Labels | Panel type |
|---|---|---|---|
| Client state | `kafka_streams_client_state` | `application_id`, `process_id`, `client_id` | Stat with value mapping |
| Thread state | `thread_thread_state` | `thread_id`, `process_id` | State timeline with value mapping |
| Recording level | `recording_level` | `process_id`, `client_id` | Stat with value mapping (0 INFO, 1 DEBUG, 2 TRACE) |
| Thread time breakdown | `process_ratio`, `poll_ratio`, `commit_ratio`, `punctuate_ratio` | `thread_id` | Stacked time series, unit percentunit |
| Records processed | `process_rate` | `thread_id` | Time series, records/s |
| Node end-to-end latency | `node_e2e_latency_min`, `node_e2e_latency_max` | `task_id`, `thread_id` | Time series |
| State store keys | `num_keys`, `estimate_num_keys` | `task_id`, `thread_id` | Time series |
| RocksDB memory | `size_all_mem_tables_bytes`, `block_cache_usage` | `task_id`, `thread_id` | Time series (bytes, and percent for the cache) |

Value mappings for state metrics are ordinals of the Java enums (`KafkaStreams.State`, `StreamThread.State`). **VERIFY** the ordinals from the Kafka source of the pinned version, do not assume them. Remember that Metrics API data arrives with a delay of a few minutes.

### 9.3 Section B of the dashboard: "Kafka Streams JMX (not in the Metrics API)"

Ten metrics, **none** of which may be in the Confluent Cloud list in 9.2. Proposed set (**VERIFY** each name, MBean, and recording level against the Kafka Streams monitoring docs for the pinned version; replace any that do not exist, and keep the rule above):

| # | Metric | MBean group | Why it matters |
|---|---|---|---|
| 1 | `alive-stream-threads` | `stream-metrics` | Are the threads up |
| 2 | `failed-stream-threads` | `stream-metrics` | Thread crashes |
| 3 | `process-latency-avg` | `stream-thread-metrics` | Processing time per record |
| 4 | `commit-latency-avg` | `stream-thread-metrics` | Commit cost |
| 5 | `poll-latency-avg` | `stream-thread-metrics` | Time waiting on the broker |
| 6 | `blocked-time-ns-total` (use `rate()`) | `stream-thread-metrics` | Time blocked on Kafka clients |
| 7 | `dropped-records-rate` (or `-total`) | `stream-task-metrics` | Late records dropped after the grace period (critical for windowing) |
| 8 | `input-buffer-bytes-total` | `stream-thread-metrics` | Buffered input, memory pressure |
| 9 | `cache-size-bytes-total` | `stream-thread-metrics` | Record cache size |
| 10 | `put-latency-avg` | `stream-state-metrics` | RocksDB write latency (probably needs `DEBUG`, see 8.3) |

Layout: one row titled clearly as JMX, panels grouped by thread/task, units set, sensible titles and descriptions. Row A and row B must be separate collapsible rows.

## 10. Gradle and scripts

### 10.1 Gradle

- Root `settings.gradle.kts` includes `producer` and `streams`. Both use the `application` plugin and a Java 21 toolchain.
- Repositories: `mavenCentral()` and `https://packages.confluent.io/maven/`.
- Logging: one SLF4J binding only, simple console output.
- Tasks that users run: `./gradlew :producer:run` and `./gradlew :streams:run`. Config path defaults to `generated/*.properties` and can be overridden with `-Pconfig=...`.
- Keep dependency lists minimal. Every dependency must be justified by use.

### 10.2 Scripts (exactly these four, `bash`, `set -euo pipefail`, short, commented)

- `scripts/setup.sh`: check tools (`terraform`, `docker`, `java`) and the two `CONFLUENT_CLOUD_*` variables, then `terraform -chdir=terraform init && apply -auto-approve`, then `docker compose -f observability/docker-compose.yml up -d`, then print the Grafana and Prometheus URLs and the next commands.
- `scripts/teardown.sh`: `docker compose ... down -v`, `terraform destroy -auto-approve`, remove `generated/`. Safe to run twice.
- `scripts/run-producer.sh`: `./gradlew :producer:run`.
- `scripts/run-streams.sh`: `./gradlew :streams:run`.

## 11. README.md must contain

1. What the demo shows (2 to 3 sentences) and the architecture picture from section 3.
2. Prerequisites: Confluent Cloud account, bootstrap Cloud API key, Terraform, Docker, Java 21.
3. Quick start: `scripts/setup.sh`, then producer and Streams in two terminals, then where to open Grafana.
4. A table of service accounts and their role bindings (copy from 6.3, using the verified names).
5. How to read the dashboard: what is in section A (Metrics API) and section B (JMX), and why Metrics API data lags.
6. The rebalance protocol note (8.5) with the actual verified result.
7. Cost warning: a Basic cluster is billed while it exists, so run `scripts/teardown.sh` when done.
8. Troubleshooting for the three most likely problems: metrics missing in Confluent Cloud (client version, `enable.metrics.push`), Prometheus cannot reach `host.docker.internal`, role binding propagation delay.

## 12. Build order and acceptance checks

Phases (stop and report after each):

1. **Terraform**: `terraform validate` passes; plan lists the resources from section 6.
2. **Gradle skeleton + producer**: `./gradlew build` passes; producer runs against the cluster and reaches about 50 msg/s.
3. **Streams app**: output topic receives counts; confirm with a console consumer or logs that counts per call and window are plausible (no more than the user pool size, and not larger than the number of messages for that call and window).
4. **Observability**: `docker compose config` passes; Prometheus targets are both UP; Confluent Cloud series for `kafka_streams` appear (allow several minutes); JMX series appear immediately.
5. **Dashboard**: every panel in 9.2 and 9.3 shows data; no panel references a metric name that does not exist.
6. **Scripts and README**: `setup.sh` then `teardown.sh` on a clean machine leave no resources behind.

Final report must list: what was verified by running, what was only statically checked, every **VERIFY** item and its outcome, and any deviation from this file with the reason.
