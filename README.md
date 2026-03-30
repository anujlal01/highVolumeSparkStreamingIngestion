# Multi-Org Real-Time Streaming Platform

Complete implementation — Java source code and Kubernetes deployment manifests.

## Project Structure

```
platform-complete/
├── streaming-platform/    ← Java Maven project (Spark jobs source code)
│   ├── pom.xml            ← Root POM — Spark 4.0.0, DBR 17.3 LTS, Scala 2.13
│   ├── common/            ← Shared library: models, config, Redis, metrics, credentials
│   ├── job1-fanout/       ← fanoutConsumer — fan-out and observability
│   ├── job2-fanin/        ← fanInConsumer — fan-in and throttle
│   ├── job3-deltawriter/  ← deltaWriterConsumer — Delta Lake writer
│   └── job4-consumer/     ← additionalConsumer — pluggable additional consumer
│
└── k8s/                   ← Kubernetes deployment (Kustomize)
    ├── README.md          ← Full platform documentation (requirements, architecture,
    │                         zones, observability, deployment guide)
    ├── base/              ← Cloud-agnostic base manifests
    ├── jobs/              ← StatefulSet + HPA + PDB per consumer
    ├── overlays/          ← AWS and Azure overlays per environment (prod/staging/dev)
    └── docker/            ← Dockerfiles and log4j2 config
```

## Quick Start

### 1. Build the Java JARs

```bash
cd streaming-platform
mvn clean package -DskipTests
```

Produces shaded JARs in each module's `target/` directory.

### 2. Build and push Docker images

```bash
# AWS
cd ..
export AWS_ACCOUNT_ID=123456789012
export AWS_REGION=us-east-1
export TAG=1.0.0

aws ecr get-login-password --region $AWS_REGION | \
  docker login --username AWS --password-stdin \
  $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com

for consumer in fanout fanin deltawriter additional; do
  docker build \
    -f k8s/docker/Dockerfile.${consumer}-consumer \
    -t $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/streaming-platform/${consumer}-consumer:$TAG \
    .
  docker push \
    $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/streaming-platform/${consumer}-consumer:$TAG
done
```

### 3. Deploy to Kubernetes

```bash
# Fill in placeholders in overlays/aws/prod/kustomization.yaml first
kubectl apply -k k8s/overlays/aws/prod
```

See `k8s/README.md` for full documentation including requirements, architecture,
all 11 zones, observability reference, and complete operational procedures.

## Java Module Reference

| Module | Consumer name | Main class | Purpose |
|---|---|---|---|
| common | — | — | Shared models, config client, Redis client, metrics, credential adapters |
| job1-fanout | fanoutConsumer | FanOutJob | Read raw topic, fan-out to per-org topics, write capacity state to Redis |
| job2-fanin | fanInConsumer | FanInJob | Read per-org topics, apply throttle, write to fan-in topic |
| job3-deltawriter | deltaWriterConsumer | DeltaWriterJob | Read fan-in topic, write to per-org Delta Lakehouse |
| job4-consumer | additionalConsumer | AdditionalConsumerJob | Read fan-in topic, pluggable processing engine |

## Technology Stack

| Component | Version |
|---|---|
| Databricks Runtime | 17.3 LTS (latest LTS as of Oct 2025) |
| Apache Spark | 4.0.0 |
| Delta Lake | 4.0.0 |
| Scala binary | 2.13 (required for Spark 4.x) |
| Java | 17 |
| Build tool | Maven |
| Redis client | Lettuce 6.3.2 (async) |
| Kafka | Self-managed, JSON serialization |
| Kubernetes deployment | StatefulSet + Spark local[*] |
| Secret management | HashiCorp Vault Agent Injector |
| Metrics | Prometheus Pushgateway |
| Audit logging | Splunk (structured JSON) |



# Multi-Org Real-Time Streaming Platform
## Kubernetes Deployment Guide

---

## Table of Contents

1. [Platform Overview](#1-platform-overview)
2. [Requirements](#2-requirements)
3. [Architecture](#3-architecture)
4. [Zone Reference](#4-zone-reference)
5. [Consumer Reference](#5-consumer-reference)
6. [Observability](#6-observability)
7. [Kubernetes Deployment Structure](#7-kubernetes-deployment-structure)
8. [Before You Deploy](#8-before-you-deploy)
9. [Building Docker Images](#9-building-docker-images)
10. [Deploying](#10-deploying)
11. [Verifying Deployment](#11-verifying-deployment)
12. [Scaling](#12-scaling)
13. [Operational Procedures](#13-operational-procedures)
14. [Environment Reference](#14-environment-reference)

---

## 1. Platform Overview

The streaming platform ingests events from thousands of organizations in real time,
routes them through a fan-out / fan-in pipeline, enforces per-sandbox throughput
guarantees, and delivers processed events to each organization's dedicated
Databricks Delta Lakehouse account.

All organizations share a single raw Kafka topic as the entry point. The platform
handles routing, isolation, throttling, and storage entirely internally. Producing
organizations publish JSON events and have no knowledge of the platform's internal
topology.

**Key capabilities:**
- Multi-organization ingestion on a single shared raw Kafka topic
- Per-sandbox throughput guarantee — configured capacity is always honoured
- Noisy neighbor protection — one org's burst cannot affect another org's throughput
- Exactly-once delivery to Delta Lake via Spark Structured Streaming checkpointing
- Multi-cloud support — Azure, AWS, and GCP (one cluster per cloud)
- Separate production and non-production pipelines on the same codebase
- Horizontally scalable — add pods to handle more partitions (max 48 per consumer)

---

## 2. Requirements

### 2.1 Functional Requirements

#### FR-1 — Multi-organization ingestion
All organizations publish JSON events to a single shared raw Kafka topic.
Each event carries a fixed platform envelope:
`org_id`, `sandbox_id`, `sandbox_type`, `is_production`, `event_type` (KV or TIMESERIES),
`event_timestamp` (Unix ms), and `payload` (org-specific JSON string, opaque to platform).
The platform supports thousands of organizations each with multiple sandboxes.
No Avro, no Schema Registry — JSON throughout. Envelope schema is fixed and identical
for all organizations.

#### FR-2 — Sandbox model
Every organization has one or more sandboxes (production, dev, stage, demo, etc.).
Each organization maps to exactly one dedicated Databricks Delta Lakehouse account.
All sandboxes for an organization share that account, isolated by partition path.
New production sandboxes are automatically routed to an assigned cluster group.
Non-production sandboxes share a single common pipeline — no per-org isolation.

#### FR-3 — Data isolation
Data from different organizations is never co-mingled in storage.
Delta tables are partitioned by:
`org / sandbox / sandbox_type / data_type (KV or TIMESERIES) / year / month / day / hour`.
The payload field is written as-is to Delta Lake — the platform never parses payload content.

#### FR-4 — Throughput guarantee
Each sandbox has a configured capacity in events/sec managed by Config Service B.
The platform guarantees delivery of at least the configured capacity for every
production sandbox at all times. Burst traffic above configured capacity is allowed
when the cluster has headroom (below 75% utilization). Default capacity is 5,000
events/sec for any sandbox not found in Config Service B.

#### FR-5 — Throttling (production sandboxes only)
Throttling is activated only when cluster utilization reaches 75% of maximum throughput.
At 75%, sandboxes sending above their configured capacity are throttled to exactly
their configured capacity — this is a hard floor, never lower. Sandboxes within
their configured capacity are never throttled even at 75% cluster load.
Throttle logic lives in exactly one place: fanInConsumer. All downstream consumers
automatically receive pre-throttled data. Messages are never dropped — excess events
remain in the per-org Kafka topic queue.

#### FR-6 — Throttle lifecycle
Throttle activates when both conditions are met simultaneously:
cluster utilization >= 75% AND sandbox rolling average > configured capacity
(sustained over a configurable rolling window of 60 or 120 seconds).
Minimum throttle duration: 5 minutes (prevents flapping).
Throttle lifts when both conditions clear AND minimum 5 minutes have elapsed.
Throttle state is persisted in Redis and survives pod restarts.

#### FR-7 — Capacity breach alert progression

| Stage | Trigger | Action | Alert |
|---|---|---|---|
| 1 — Warning | Rolling avg > capacity. Cluster below 75%. | No throttle. Full flow. | FYI warning to Splunk + Prometheus |
| 2 — Throttled | Cluster >= 75% AND sandbox over capacity. | Throttle to configured capacity (hard floor). Min 5 minutes. | Severe alert to Splunk + Prometheus |
| 3 — Support intervention | Throttle active. Org ignores alerts. | Support disables sandbox via Config Service B. Expected last resort before data loss. | Operational action |
| 4 — Data loss | Support fails to act. Kafka retention.bytes exceeded. | Kafka drops oldest messages. Should never occur if Stage 3 is actioned. | Severe data loss alert |

#### FR-8 — Kafka retention
All per-org Kafka topics retain data for 1 day (retention.ms = 86400000).
Each per-org topic has a per-org retention.bytes limit. A severe data loss alert
fires when retention.bytes is exceeded.

#### FR-9 — Non-production pipeline
Non-production events share a single fat Kafka topic (platform-nonprod-events)
and a single shared Spark cluster. No throttling. Cluster capacity is the only
consumption control. One noisy non-prod sandbox may delay others — accepted.
Same four consumers, same code, different startup properties (THROTTLE_ENABLED=false).

#### FR-10 — Extensible consumer model
Multiple independent consumer groups read from the same pre-throttled fan-in topic.
deltaWriterConsumer writes events to Delta Lake.
additionalConsumer is a pluggable additional consumer (segmentation, alerting, data quality, etc.).
Adding a new consumer requires no changes to existing consumers — deploy a new
StatefulSet with its own consumer group, checkpoint directory, and purpose.

#### FR-11 — Credential management
One platform master token stored in HashiCorp Vault, injected at pod startup by
the Vault Agent sidecar. Per-org credentials (storage access key, encryption key,
API code) stored in a dedicated Credential Service, fetched using the master token.
Credentials cached in memory for 24 hours. Cloud type determined by
CLUSTER_CLOUD_TYPE startup property — one cluster serves one cloud only.

#### FR-12 — New org onboarding
Sandbox provisioning service creates the per-org Kafka topic, updates Config Service A,
and triggers a fanInConsumer query restart via the management API. The streaming query
restarts in seconds. Spark checkpoint preserves all offsets — no data loss.
Non-production sandbox onboarding requires no restart.

### 2.2 Non-Functional Requirements

- **Throughput:** millions of events/sec across all organizations
- **Fault tolerance:** no data loss on pod failure; exactly-once to Delta Lake via Spark checkpointing
- **Scalability:** add pods (up to 48 per consumer = Kafka partition limit) with no code changes
- **Exactly-once:** Spark Structured Streaming checkpoint + Kafka offset management per pod
- **Low operational overhead:** throttle logic in one place; downstream consumers are simple readers
- **Config-driven:** cluster assignments and capacities managed via external config services with 1-hour incremental refresh
- **Security:** secrets never in ConfigMaps or environment variables; Vault Agent injects all sensitive values at pod startup as in-memory files
- **Observability:** real-time Prometheus + Grafana dashboards; full audit trail in Splunk

---

## 3. Architecture

### 3.1 Pattern — Fan-Out / Fan-In

All organizations publish to one shared raw Kafka topic. fanoutConsumer fans events
out to per-org Kafka topics (production) or a shared fat topic (non-production).
fanInConsumer reads per-org topics, applies throttle, and publishes pre-throttled
events to a fan-in topic. All downstream consumers read only from the fan-in topic
and receive pre-throttled data automatically — no throttle logic needed downstream.

```
  Org A ──┐
  Org B ──┼──► platform-raw-events ──► fanoutConsumer ──► org-A-events ─┐
  Org C ──┘         (Zone 2)              (Zone 3)        org-B-events  ├─► fanInConsumer ──► fanin-topic ──► deltaWriterConsumer (Zone 8)
                                                           org-C-events ─┘     (Zone 6)       (Zone 7)    └──► additionalConsumer (Zone 9)

  Non-prod ──────────────────────────► fanoutConsumer ──► platform-nonprod-events ──► fanInConsumer (THROTTLE=false) ──► deltaWriterConsumer
```

### 3.2 Technology Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Kafka serialization | JSON — no Avro, no Schema Registry | Envelope schema is fixed for all orgs. Human-readable. Zero extra infrastructure. |
| Operational state | Redis (Lettuce async Java client) | Sub-millisecond reads on hot processing path. Survives pod restarts. |
| Audit and history | Splunk structured JSON logging | All state changes logged as structured JSON. No Delta audit tables. |
| Checkpoint storage | Cloud storage directly (ADLS / S3 / GCS) | Durable, portable, independent of pod lifecycle. Not DBFS. |
| Config refresh | 1-hour incremental refresh (modified_since) | Bulk fetch at startup. Lightweight incremental every hour. |
| Credential refresh | 24-hour incremental refresh | Infrequent rotation does not justify shorter TTL. |
| New org onboarding | Query restart — not pod restart | Sandbox provisioning service triggers fanInConsumer query restart via management API. Seconds, not minutes. Checkpoint preserves offsets. |
| Non-prod throttle | THROTTLE_ENABLED=false | Same code as production. Cluster capacity is the only consumption control. Best-effort. |
| Delta write failure | Skip and continue with 3 retries | Permanent failures (auth, invalid key) skip immediately. Transient failures retry 2s/4s/8s. Critical alert after 3 consecutive failures per org. |
| Deployment model | StatefulSet + Spark local[*] | Stable pod identity for unique checkpoints per pod. Simpler than Spark cluster mode. Scale by adding pods up to partition count. |

---

## 4. Zone Reference

### Zone 1 — Producers
Organization applications publishing JSON events. No rate limiting at this layer.
Producers have no knowledge of the platform's internal routing or throttle mechanisms.

### Zone 2 — Raw Kafka Topic
Single shared topic receiving events from all organizations and all sandboxes.
48 partitions. JSON format. 1-day retention. Unfiltered and unthrottled.
All orgs co-mingled at this layer — separation happens in Zone 3.

### Zone 3 — fanoutConsumer (Fan-Out and Observability)
Reads raw topic. Validates envelopes. Drops malformed and disabled-sandbox events.
Counts incoming events per org+sandbox and computes rolling average events/sec.
Writes capacity state to Redis (read by fanInConsumer for throttle decisions).
Logs FYI capacity breach warning to Splunk when sandbox exceeds configured capacity
but cluster is below 75% (no throttle yet — informational only).
Routes production events to per-org Kafka topics.
Routes non-production events to the shared platform-nonprod-events fat topic.
30-second micro-batch trigger. StatefulSet — 3 pods prod, HPA max 48.

### Zone 4 — Per-Org Kafka Topics (Production only)
One Kafka topic per organization. 48 partitions each. 1-day retention. Per-org retention.bytes.
Acts as the primary backlog buffer — excess events accumulate here when an org bursts above capacity.
Isolates organizations — one org's burst fills only its own topic.
Kafka consumer lag per topic is the backlog signal per org — monitored in Grafana.

### Zone 5 — External Configuration and Credential Services
Three external REST/JSON services built and operated by separate teams.
All use bulk fetch at startup + 1-hour incremental refresh using modified_since.
All use checkpoint fallback — pods never fail to start due to service unavailability.

- **Config Service A:** org-to-cluster mapping. Returns org_id → cluster_id, org_kafka_topic, fanin_topic.
- **Config Service B:** sandbox capacity. Returns configured_capacity_per_sec, is_enabled, rolling_window_seconds per sandbox; cluster max throughput and throttle thresholds.
- **Credential Service:** per-org credentials (org_secret, org_encryption_key, api_code). Authenticated via PLATFORM_MASTER_TOKEN Bearer token. 24-hour refresh.

### Zone 6 — fanInConsumer (Fan-In and Throttle)
The only place in the platform where throttle logic exists.
Subscribes to all per-org Kafka topics for this cluster (from Config Service A).
Measures cluster throughput per 30-second trigger.
Applies per-sandbox throttle when BOTH conditions are met:
cluster utilization >= 75% AND sandbox is over capacity (from Redis capacity state).
Throttle enforces configured capacity as a hard floor. Minimum 5-minute duration.
Persists throttle state to Redis — survives pod restarts and query restarts.
Degrades gracefully on Redis unavailability — uses last known in-memory state.
Routes permitted events to the fan-in Kafka topic.
Exposes management API on port 9090 for query restart on new org onboarding.
Non-production: THROTTLE_ENABLED=false — reads shared fat topic, passes all events through.
StatefulSet — 3 pods prod, HPA max 48.

### Zone 7 — Fan-In Kafka Topics
One fan-in topic per production cluster group. One shared topic for non-production.
48 partitions. JSON. 1-day retention.
Carries only pre-throttled, permitted-rate events.
Multiple independent consumer groups read from this topic.
Adding a new consumer requires no changes to any existing consumer.

### Zone 8 — deltaWriterConsumer (Delta Writer)
Reads from fan-in topic. Independent consumer group from additionalConsumer.
Fetches per-org credentials from Credential Service (24-hour in-memory cache).
Configures cloud storage access per org via CloudCredentialAdapter (Azure / AWS / GCP).
Writes to each org's Delta Lakehouse account partitioned by:
org / sandbox / sandbox_type / data_type / year / month / day / hour.
Exception-aware 3-retry with exponential backoff (2s / 4s / 8s).
Permanent failures (auth, invalid key) skip immediately — no retries.
Critical alert after 3 consecutive batch failures for same org.
Events for orgs with no credentials stay in Kafka — retried on next trigger.
Exactly-once delivery guaranteed by Spark checkpoint.
StatefulSet — 3 pods prod, HPA max 48.

### Zone 9 — additionalConsumer (Additional Consumer Pattern)
Reads from fan-in topic with independent consumer group from deltaWriterConsumer.
No throttle logic — receives pre-throttled data.
Pluggable processing via ConsumerEngine interface (Java ServiceLoader SPI).
First use case: segmentation engine (separate design document).
Future use cases: data quality, real-time alerting, CDC publishing.
Each additional consumer type is a separate StatefulSet with its own
CONSUMER_PURPOSE env var, consumer group, checkpoint path, and image.
StatefulSet — 3 pods prod, HPA max 48.

### Zone 10 — Non-Production Shared Pipeline
Same four consumers running against the shared non-prod Kafka topic.
Same code, different startup properties. THROTTLE_ENABLED=false.
Smaller pods in staging/dev overlays. Best-effort. One fat shared topic instead
of per-org topics. Cluster capacity is the only consumption control.

### Zone 11 — Observability
Prometheus Pushgateway receives metrics from all consumers after each foreachBatch.
Grafana dashboards visualize ingest rate, processed rate, throttle gap, consumer lag,
cluster utilization, and Delta write health.
Redis holds live operational state — capacity rolling averages and throttle state.
Splunk receives structured JSON audit logs for all state change events.
Kafka consumer lag (scraped by Prometheus from Kafka) serves as the backlog signal per org.

---

## 5. Consumer Reference

| Consumer | Reads from | Writes to | Throttles? | Replicas (prod) | Max replicas |
|---|---|---|---|---|---|
| fanoutConsumer | Raw Kafka topic | Per-org topics + non-prod fat topic + Redis | No | 3 | 48 |
| fanInConsumer | Per-org topics (prod) / fat topic (non-prod) | Fan-in topic + Redis throttle state | Yes (prod only) | 3 | 48 |
| deltaWriterConsumer | Fan-in topic | Per-org Delta Lakehouse + Prometheus | No | 3 | 48 |
| additionalConsumer | Fan-in topic (independent group) | Delta Lake results + Prometheus | No | 3 | 48 |

**Pod identity and checkpoint uniqueness:**
Each pod appends its StatefulSet ordinal to CLUSTER_ID and CHECKPOINT_BASE_PATH at startup:
```
fanout-consumer-0 → CLUSTER_ID=prod-cluster-aws-1-0  CHECKPOINT=.../pod-0/
fanout-consumer-1 → CLUSTER_ID=prod-cluster-aws-1-1  CHECKPOINT=.../pod-1/
fanout-consumer-2 → CLUSTER_ID=prod-cluster-aws-1-2  CHECKPOINT=.../pod-2/
```
This guarantees each pod has a unique Kafka consumer group and independent checkpoint.
Never share checkpoints between pods — causes offset corruption and data loss.

**Kafka partition assignment and parallelism:**
With 48 partitions and 3 pods, each pod handles 16 Kafka partitions.
Scale to 6 pods → 8 partitions each. Scale to 48 pods → 1 partition each.
Never exceed 48 pods — excess pods receive no partitions and sit idle.
Within each pod, Spark local[*] uses all 16 CPU cores — events are NOT processed
one at a time. Up to 16 tasks run in parallel within each 30-second micro-batch.

---

## 6. Observability

### 6.1 Prometheus Metrics

All consumers push metrics to Prometheus Pushgateway at end of each foreachBatch.

**fanoutConsumer — key metrics:**

| Metric | Purpose |
|---|---|
| incoming_events_total | Total events received per org+sandbox+event_type. Zone 1 ingest rate. |
| incoming_avg_per_sec | Rolling average events/sec per sandbox. Drives capacity breach detection. |
| sandbox_over_capacity | 1 if sandbox exceeds configured capacity. FYI — no throttle yet at this stage. |
| malformed_events_dropped_total | Events dropped due to invalid envelope fields. |
| disabled_sandbox_events_dropped_total | Events dropped for disabled sandboxes. |
| redis_write_failure_total | Redis write failures. Pipeline continues in degraded mode. |

**fanInConsumer — key metrics:**

| Metric | Purpose |
|---|---|
| cluster_utilization_pct | Cluster throughput as % of max. Primary throttle trigger at 75%. |
| sandbox_throttle_active | 1 if sandbox is currently throttled. Drives severe alert in Grafana. |
| sandbox_throttle_duration_seconds | How long this sandbox has been throttled. |
| permitted_events_total | Events written to fan-in topic. Zone 7 processed rate. |
| throttled_events_total | Events held back by throttle. Excess stay in Kafka queue. |
| redis_read_failure_total | Redis read failures. In-memory fallback used. |

**deltaWriterConsumer — key metrics:**

| Metric | Purpose |
|---|---|
| delta_events_written_total | Events successfully written to Delta per org+sandbox+event_type. |
| delta_write_failure_total | Delta write failures after all retries exhausted. |
| delta_write_consecutive_failures | Consecutive batch failures per org. Alert when >= 3. |
| credential_missing_org_skipped_total | Orgs skipped — credentials not in cache. |

**All consumers:**

| Metric | Purpose |
|---|---|
| config_cache_age_seconds | Age of config cache. Alert when > 2 hours. |
| redis_available | 1 = Redis healthy. 0 = degraded mode (in-memory fallback active). |
| *_batch_duration_ms | foreachBatch processing time. Alert when consistently > 25s (near 30s trigger). |

### 6.2 Grafana Dashboards

**Platform Overview:** incoming events/sec per org, processed events/sec per org,
throttle gap (incoming minus processed — Prometheus recording rule),
Kafka consumer lag per org topic, cluster utilization % across all clusters.

**Throttle Dashboard:** sandboxes currently throttled, throttle duration per sandbox,
cluster utilization trend, sandbox rolling average vs configured capacity.

**Operations Dashboard:** Delta write failure rate per org, consecutive failure alerts,
config cache age across all pods, Redis availability, pod count per consumer,
batch duration alerts.

### 6.3 Redis Operational State

Two key namespaces — live operational state, not audit records.

**Capacity state** (written by fanoutConsumer every 30s, read by fanInConsumer):
```
Key:   capacity:{org_id}:{sandbox_id}
Value: { "avg_per_sec": 12500.0, "is_over_capacity": true,
         "configured_capacity": 10000, "last_updated": "..." }
TTL:   2 x rolling_window_seconds — auto-expires if fanoutConsumer stops writing
```

**Throttle state** (written and read by fanInConsumer):
```
Key:   throttle:{org_id}:{sandbox_id}
Value: { "is_throttled": true, "throttle_start_time": "2024-01-15T10:25:00Z" }
TTL:   None — explicitly deleted when throttle is lifted
```

Redis unavailability degrades gracefully:
- fanoutConsumer skips Redis write, logs warning to Splunk, continues fan-out
- fanInConsumer uses last known in-memory state; skips throttle if no state; continues

### 6.4 Splunk Audit Logging

All state change events are logged as structured JSON to Splunk.
Splunk is the system of record for history and audit — no Delta audit tables needed.

| Event | Logged by | Key fields |
|---|---|---|
| capacity_breach | fanoutConsumer | org_id, sandbox_id, avg_per_sec, configured_capacity |
| disabled_sandbox_events_dropped | fanoutConsumer | org_id, sandbox_id, count |
| throttle_activated | fanInConsumer | org_id, sandbox_id, cluster_id |
| throttle_lifted | fanInConsumer | org_id, sandbox_id, duration_seconds |
| delta_write_failed | deltaWriterConsumer | org_id, batch_id, attempts, permanent, consecutive_failures, error |
| delta_write_critical_alert | deltaWriterConsumer | org_id, consecutive_failures |
| credential_missing | deltaWriterConsumer | org_id, events_skipped |
| query_restart_triggered | fanInConsumer | cluster_id |
| query_restart_complete | fanInConsumer | cluster_id |
| using_checkpoint_config | All consumers | name (config-a, config-b, credentials) |

**Example Splunk queries:**
```
# Throttle activations in last 24 hours
event=throttle_activated | stats count by org_id, sandbox_id

# Orgs with critical Delta write failures
event=delta_write_critical_alert | stats max(consecutive_failures) by org_id

# Capacity breach history for a specific org
event=capacity_breach org_id="org-123" | timechart avg(avg_per_sec)
```

---

## 7. Kubernetes Deployment Structure

```
k8s/
├── README.md                           ← This file
├── base/                               ← Cloud-agnostic base manifests
│   ├── kustomization.yaml
│   ├── namespaces.yaml                 ← streaming-prod, streaming-staging, streaming-dev
│   ├── configmaps/
│   │   └── platform-config.yaml       ← Non-sensitive config (topics, cluster ID,
│   │                                     checkpoint path, throttle flag, consumer purpose)
│   ├── rbac/
│   │   └── rbac.yaml                  ← ServiceAccount, Role, RoleBinding
│   └── secrets/
│       └── vault-config.yaml          ← Vault Agent secret path reference
├── jobs/                               ← One manifests.yaml per consumer
│   │                                     Each contains: StatefulSet + headless Service
│   │                                     + HPA + PDB
│   ├── fanout-consumer/manifests.yaml
│   ├── fanin-consumer/manifests.yaml   ← Also contains management API Service (port 9090)
│   ├── deltawriter-consumer/manifests.yaml
│   └── additional-consumer/manifests.yaml
├── overlays/                           ← Cloud + environment specific patches
│   ├── aws/
│   │   ├── prod/kustomization.yaml     ← ECR images, IRSA annotation, prod config
│   │   ├── staging/kustomization.yaml  ← 1 replica, smaller resources, HPA max 4
│   │   └── dev/kustomization.yaml      ← 1 replica, minimal resources, HPA disabled
│   └── azure/
│       ├── prod/kustomization.yaml     ← ACR images, Workload Identity, prod config
│       ├── staging/kustomization.yaml
│       └── dev/kustomization.yaml
└── docker/
    ├── Dockerfile.fanout-consumer      ← Multi-stage: build on JDK, run on lean JRE
    ├── Dockerfile.fanin-consumer
    ├── Dockerfile.deltawriter-consumer
    ├── Dockerfile.additional-consumer
    └── log4j2.properties               ← JSON structured logging for Splunk
```

---

## 8. Before You Deploy

### 8.1 Required placeholder substitutions

**AWS overlays** (`overlays/aws/*/kustomization.yaml`):

| Placeholder | Description | Example |
|---|---|---|
| `<AWS_ACCOUNT_ID>` | 12-digit AWS account ID | `123456789012` |
| `<AWS_REGION>` | AWS region for ECR | `us-east-1` |

**Azure overlays** (`overlays/azure/*/kustomization.yaml`):

| Placeholder | Description | Example |
|---|---|---|
| `<ACR_NAME>` | Azure Container Registry name | `platformacr` |
| `<MANAGED_IDENTITY_CLIENT_ID>` | Workload Identity client ID per environment | UUID format |

### 8.2 Vault secrets required before deployment

```
secret/streaming-platform/platform-master-token
  token: "hvs.CAESIJ..."

secret/streaming-platform/redis-url
  url: "redis://redis-host:6379"

secret/streaming-platform/kafka-credentials
  bootstrap_servers: "kafka1:9092,kafka2:9092,kafka3:9092"

secret/streaming-platform/prometheus-url
  url: "http://pushgateway:9091"

secret/streaming-platform/config-service-urls
  service_a_url: "https://config-service-a.internal"
  service_b_url: "https://config-service-b.internal"

secret/streaming-platform/credential-service-url
  url: "https://credential-service.internal"

secret/streaming-platform/global-encryption-key
  key: "arn:aws:kms:..."   (or Azure Key Vault URI / GCP KMS key resource name)
```

### 8.3 Prerequisites

- `kubectl` >= 1.28
- `kustomize` >= 5.0
- HashiCorp Vault Agent Injector installed in the cluster
- AWS: EKS cluster with IRSA enabled
- Azure: AKS cluster with Workload Identity enabled
- Kafka topics pre-created with 48 partitions each:
    - `platform-raw-events`
    - `platform-nonprod-events`
    - Per-org topics as defined in Config Service A
    - Fan-in topics as defined in Config Service A

---

## 9. Building Docker Images

Run all docker commands from the root of the `streaming-platform/` Maven project.

### AWS (ECR)

```bash
export AWS_ACCOUNT_ID=123456789012
export AWS_REGION=us-east-1
export TAG=1.0.0

aws ecr get-login-password --region $AWS_REGION | \
  docker login --username AWS --password-stdin \
  $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com

for consumer in fanout fanin deltawriter additional; do
  docker build \
    -f k8s/docker/Dockerfile.${consumer}-consumer \
    -t $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/streaming-platform/${consumer}-consumer:$TAG \
    .
  docker push \
    $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/streaming-platform/${consumer}-consumer:$TAG
done
```

### Azure (ACR)

```bash
export ACR_NAME=platformacr
export TAG=1.0.0

az acr login --name $ACR_NAME

for consumer in fanout fanin deltawriter additional; do
  docker build \
    -f k8s/docker/Dockerfile.${consumer}-consumer \
    -t $ACR_NAME.azurecr.io/streaming-platform/${consumer}-consumer:$TAG \
    .
  docker push \
    $ACR_NAME.azurecr.io/streaming-platform/${consumer}-consumer:$TAG
done
```

---

## 10. Deploying

```bash
# AWS
kubectl apply -k k8s/overlays/aws/prod
kubectl apply -k k8s/overlays/aws/staging
kubectl apply -k k8s/overlays/aws/dev

# Azure
kubectl apply -k k8s/overlays/azure/prod
kubectl apply -k k8s/overlays/azure/staging
kubectl apply -k k8s/overlays/azure/dev

# Preview without applying
kubectl kustomize k8s/overlays/aws/prod
```

---

## 11. Verifying Deployment

```bash
# Check all pods — 2/2 = main container + Vault Agent sidecar both running
kubectl get pods -n streaming-prod

# Expected output (3 replicas each in prod):
# fanout-consumer-0       2/2   Running   0   3m
# fanout-consumer-1       2/2   Running   0   3m
# fanout-consumer-2       2/2   Running   0   3m
# fanin-consumer-0        2/2   Running   0   3m
# ...

# Stream logs from a specific pod
kubectl logs -n streaming-prod fanout-consumer-0 -c fanout-consumer --follow

# Verify Vault secrets were injected
kubectl exec -n streaming-prod fanout-consumer-0 -c fanout-consumer \
  -- ls /vault/secrets/

# Check HPA is active
kubectl get hpa -n streaming-prod

# Check PodDisruptionBudgets
kubectl get pdb -n streaming-prod
```

---

## 12. Scaling

### Automatic scaling (HPA)

| Consumer | Scale-up window | Scale-down window | Up step | Down step |
|---|---|---|---|---|
| fanoutConsumer | 2 min | 5 min | +2 pods / 60s | -1 pod / 120s |
| fanInConsumer | 2 min | 10 min | +2 pods / 60s | -1 pod / 180s |
| deltaWriterConsumer | 2 min | 10 min | +2 pods / 60s | -1 pod / 180s |
| additionalConsumer | 2 min | 5 min | +2 pods / 60s | -1 pod / 120s |

fanInConsumer and deltaWriterConsumer have longer scale-down windows because:
fanInConsumer scale-down triggers Kafka partition rebalance (brief pause).
deltaWriterConsumer scale-down means new pods must re-fetch all org credentials (30-60s startup delay).

### Manual scaling (ops team)

```bash
kubectl scale statefulset fanout-consumer -n streaming-prod --replicas=6
kubectl scale statefulset deltawriter-consumer -n streaming-prod --replicas=12
```

Hard limit: never exceed 48 pods — excess pods receive no Kafka partitions and sit idle.

---

## 13. Operational Procedures

### New org onboarding — trigger fanInConsumer query restart

```bash
# Via management API (from within cluster)
kubectl port-forward -n streaming-prod svc/fanin-consumer-mgmt 9090:9090
curl -X POST http://localhost:9090/api/v1/query/restart

# Or rolling pod restart (checkpoint-safe)
kubectl rollout restart statefulset/fanin-consumer -n streaming-prod
```

### Rolling update (new image version)

```bash
# Update image tag in overlay kustomization.yaml then:
kubectl apply -k k8s/overlays/aws/prod
kubectl rollout status statefulset/fanout-consumer -n streaming-prod
```

### Disabling a sandbox (Stage 3 support intervention)

Set `is_enabled: false` in Config Service B for the sandbox.
fanoutConsumer picks up the change on next 1-hour config refresh.
For immediate effect:
```bash
kubectl rollout restart statefulset/fanout-consumer -n streaming-prod
```

### Rotating PLATFORM_MASTER_TOKEN

```bash
vault kv put secret/streaming-platform/platform-master-token token="hvs.NEW_TOKEN"

# Restart consumers that use the token (Vault Agent re-injects on pod restart)
kubectl rollout restart statefulset/fanout-consumer -n streaming-prod
kubectl rollout restart statefulset/deltawriter-consumer -n streaming-prod
```
Keep the old token valid in Vault until all pods have successfully restarted.

---

## 14. Environment Reference

| Setting | Production | Staging | Dev |
|---|---|---|---|
| Namespace | streaming-prod | streaming-staging | streaming-dev |
| Replicas per consumer | 3 | 1 | 1 |
| CPU (request / limit) | 14 / 16 | 4 / 8 | 2 / 4 |
| Memory (request / limit) | 30Gi / 32Gi | 8Gi / 16Gi | 4Gi / 8Gi |
| HPA min / max | 2 / 48 | 1 / 4 | 1 / 1 (disabled) |
| THROTTLE_ENABLED | true | false | false |
| Image tag | 1.0.0 (pinned) | 1.0.0-staging | latest |
| Kafka partitions | 48 | 48 | 48 |
| Checkpoint (AWS) | s3a://platform-ops-prod/checkpoints | s3a://platform-ops-staging/checkpoints | s3a://platform-ops-dev/checkpoints |
| Checkpoint (Azure) | abfss://checkpoints@platformopsazure... | abfss://checkpoints@platformopsstaging... | abfss://checkpoints@platformopsdev... |
| Vault role | streaming-platform-{cloud}-prod | streaming-platform-{cloud}-staging | streaming-platform-{cloud}-dev |
