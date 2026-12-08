# Data Catalog with DataHub

![Python](https://img.shields.io/badge/Python-3.13_|_3.12-4B8BBE.svg?style=flat&logo=python&logoColor=FFD43B&labelColor=306998)
[![DataHub](https://img.shields.io/badge/DataHub-1.9.x-1890FF?style=flat&labelColor=141414)](https://docs.datahub.com/)
[![Kafka](https://img.shields.io/badge/Confluent_Platform-8.2-1890FF?style=flat&logo=apachekafka&logoColor=white&labelColor=141414)](https://docs.confluent.io/platform/current/)
[![Helm](https://img.shields.io/badge/Helm-0F1689?style=flat&logo=helm&logoColor=white&labelColor=0F1689)](https://helm.sh/docs/topics/charts/)
[![Docker](https://img.shields.io/badge/Docker-329DEE?style=flat&logo=docker&logoColor=white&labelColor=329DEE)](https://docs.docker.com/get-docker/)

This is a reference implementation of DataHub's production topology (GMS, frontend, and separate MCE/MAE consumers) using Docker Compose.

> **Docker Compose here is for local development only.** Cloud environments run on Kubernetes, deployed with the DataHub Helm charts.

Helm Charts: https://github.com/acryldata/datahub-helm

![DataHub Architecture](../.assets/datahub-architecture.svg)

### Core Services

| Service                  | Purpose |
|--------------------------|---|
| **datahub-gms**          | Generalized Metadata Service. The central API server that handles all metadata CRUD operations, search, and graph queries |
| **datahub-frontend**     | React-based Web UI for browsing metadata, lineage, and managing the data catalog |
| **datahub-mae-consumer** | Metadata Change Log consumer. Processes committed metadata changes and updates secondary indexes (OpenSearch) to keep search and graph in sync with the primary database |
| **datahub-mce-consumer** | Metadata Change Proposal consumer. Processes inbound ingestion proposals from Kafka and writes them to the primary database (PostgreSQL) |

### Infrastructure Dependencies

| Service | Purpose |
|---|---|
| **datahub-postgres** | PostgreSQL as the primary metadata storage backend |
| **datahub-opensearch** | OpenSearch 3.x for full-text search and graph traversal (`GRAPH_SERVICE_IMPL=elasticsearch`) |
| **datahub-kafka-broker0** | Kafka broker (KRaft mode, no ZooKeeper) used as the event streaming backbone for metadata change events (MCP/MCL) |
| **datahub-schema-registry** | Confluent Schema Registry for Avro schema management of Kafka topics |

### System Update Job (runs once, then exits)

| Service | Purpose |
|---|---|
| **datahub-upgrade** | Runs `-u SystemUpdate` to set up and migrate everything GMS depends on: PostgreSQL schema (`DATAHUB_SQL_SETUP_ENABLED`, replaces the former `postgres-setup` and `elasticsearch-setup` containers since 1.6.0), OpenSearch indices and mappings, Kafka topics, bootstrap configs, and BrowsePathsV2 backfills. Must run on every version change before GMS starts. On repeated runs of the same version it's effectively a no-op and exits quickly |

## Getting Started

**1.** Spin up the whole stack with:

```shell
docker compose up -d
```

**2.** Access [DataHub Web UI on http://localhost:9002](http://localhost:9002)

## DataHub Custom Recipe Ingestion

### Endpoints: Local vs Kubernetes

The recipes (`recipes/*.yml`) and `Dockerfile.*` are environment-agnostic: no host is hardcoded, and every endpoint is injected through env vars. The `host.docker.internal` values in the examples below apply **only to the local Docker Compose stack** (Kafka is `:9092` from the host and `:9093` from containers). On Kubernetes, point the same variables at in-cluster service DNS names instead:

| Env var                           | Local (Docker Compose)                | Kubernetes                                                    |
|-----------------------------------|---------------------------------------|---------------------------------------------------------------|
| `DATAHUB_REST_SERVER`             | `http://host.docker.internal:9090`    | `http://<gms-svc>.<namespace>.svc.cluster.local:8080`         |
| `DATAHUB_KAFKA_BOOTSTRAP_SERVERS` | `host.docker.internal:9092` (host) / `:9093` (container) | `<kafka-svc>.<namespace>.svc.cluster.local:9092` |
| `DATAHUB_SCHEMA_REGISTRY_URL`     | `http://host.docker.internal:8081`    | `http://<schema-registry-svc>.<namespace>.svc.cluster.local:8081` |

The `<...>` placeholders depend on the Helm release name and namespace.

### Stateful Ingestion with datahub-kafka Sink

- Metadata events (table schemas, lineage, views, etc.) are pushed to Kafka, which GMS consumes asynchronously — this is typically higher throughput and decouples the ingestion pipeline from GMS availability.
- Pipeline state (what was seen in the last run) is read/written via the REST API (datahub_api). This is how `remove_stale_metadata` works — it compares the current run's entities against the previous run's state stored in GMS, and emits soft-delete events for anything that disappeared (e.g., a dropped table).

So the two channels serve different purposes: Kafka for the bulk metadata flow, REST for the lightweight state bookkeeping.

### Stateful Ingestion with datahub-rest Sink

- Both metadata events and pipeline state are sent through the same REST API (GMS). This is simpler to configure since no separate `datahub_api` block is needed — the sink itself handles state management.
- Ingestion is synchronous: each metadata event is written directly to GMS and acknowledged before the next one is sent. This makes it easier to debug but may have lower throughput compared to the Kafka sink.
- Stateful ingestion (`remove_stale_metadata`) works out of the box with no additional configuration beyond enabling it in the source config.

### BigQuery

**3.1.** Local Run:
```shell
export DATAHUB_REST_SERVER=http://host.docker.internal:9090
export DATAHUB_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092
export DATAHUB_SCHEMA_REGISTRY_URL=http://host.docker.internal:8081
```
```shell
uv run datahub ingest -c recipes/bigquery.yml
```

**3.2** Docker run:
```shell
docker build -t datahub-bigquery-ingest:latest -f Dockerfile.bigquery .
```
```shell
docker run --rm \
  -e DATAHUB_REST_SERVER=http://host.docker.internal:9090 \
  -e DATAHUB_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9093 \
  -e DATAHUB_SCHEMA_REGISTRY_URL=http://host.docker.internal:8081 \
  -v ${GOOGLE_APPLICATION_CREDENTIALS}:/secrets/gcp_credentials.json \
  datahub-bigquery-ingest:latest
```

### PostgreSQL

**4.1.** Local Run:
```shell
export DATAHUB_REST_SERVER=http://host.docker.internal:9090
export DATAHUB_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092
export DATAHUB_SCHEMA_REGISTRY_URL=http://host.docker.internal:8081
export POSTGRES_HOST=host.docker.internal
export POSTGRES_PORT=5432
export POSTGRES_DB=${POSTGRES_DB}
export POSTGRES_USER=${POSTGRES_USER}
export POSTGRES_PASSWORD=${POSTGRES_PASSWORD}
```
```shell
uv run datahub ingest -c recipes/postgres.yml
```

**4.2.** Docker run:
```shell
docker build -t datahub-postgres-ingest:latest -f Dockerfile.postgres .
```
```shell
docker run --rm \
  -e DATAHUB_REST_SERVER=http://host.docker.internal:9090 \
  -e DATAHUB_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9093 \
  -e DATAHUB_SCHEMA_REGISTRY_URL=http://host.docker.internal:8081 \
  -e POSTGRES_HOST=host.docker.internal \
  -e POSTGRES_PORT=5432 \
  -e POSTGRES_DB=${POSTGRES_DB} \
  -e POSTGRES_USER=${POSTGRES_USER} \
  -e POSTGRES_PASSWORD=${POSTGRES_PASSWORD} \
  datahub-postgres-ingest:latest
```

### Metabase

**5.1.** Local Run:
```shell
export DATAHUB_REST_SERVER=http://host.docker.internal:9090
export DATAHUB_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092
export DATAHUB_SCHEMA_REGISTRY_URL=http://host.docker.internal:8081
export METABASE_URL=http://host.docker.internal:3000
export METABASE_API_KEY=${METABASE_API_KEY}
```
```shell
uv run datahub ingest -c recipes/metabase.yml
```

**5.2.** Docker run:
```shell
docker build -t datahub-metabase-ingest:latest -f Dockerfile.metabase .
```
```shell
docker run --rm \
  -e DATAHUB_REST_SERVER=http://host.docker.internal:9090 \
  -e DATAHUB_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9093 \
  -e DATAHUB_SCHEMA_REGISTRY_URL=http://host.docker.internal:8081 \
  -e METABASE_URL=http://host.docker.internal:3000 \
  -e METABASE_API_KEY=${METABASE_API_KEY} \
  datahub-metabase-ingest:latest
```

## TODO's:
- [x] Single-broker Kafka Cluster (with KRaft)
- [x] Spin-up DataHub using Kafka-Kraft
- [x] Build a Docker Image for ingesting custom recipes (e.g.: dbt-core)
