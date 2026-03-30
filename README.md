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
