# Spark → DataHub OpenLineage

![Python](https://img.shields.io/badge/Python-3.11-4B8BBE.svg?style=flat&logo=python&logoColor=FFD43B&labelColor=306998)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.8-262A38?style=flat-square&logo=apachespark&logoColor=E36B22&labelColor=262A38)](https://spark.apache.org/docs/3.5.8/api/python/user_guide/index.html)
[![Scala](https://img.shields.io/badge/Scala-2.12-262A38?style=flat-square&logo=scala&logoColor=E03E3C&labelColor=262A38)](https://sdkman.io/)
[![JDK](https://img.shields.io/badge/JDK-17-35667C?style=flat&logo=openjdk&logoColor=FFFFFF&labelColor=1D213B)](https://sdkman.io/)
[![Acryl-Spark](https://img.shields.io/badge/acryl--spark--lineage-1.9.0.3-262A38?style=flat-square&logo=lineageos&logoColor=73A4BC&labelColor=262A38)](https://docs.datahub.com/docs/metadata-integration/java/acryl-spark-lineage)
[![uv](https://img.shields.io/badge/astral/uv-261230?style=flat&logo=uv&logoColor=DE5FE9&labelColor=261230)](https://docs.astral.sh/uv/getting-started/installation/)
[![Docker](https://img.shields.io/badge/Docker-329DEE?style=flat&logo=docker&logoColor=white&labelColor=329DEE)](https://docs.docker.com/get-docker/)

![License](https://img.shields.io/badge/license-CC--BY--SA--4.0-31393F?style=flat&logo=creativecommons&logoColor=black&labelColor=white)


## Databricks Runtime compatibility

This setup (Spark 3.5.8, Scala 2.12, Java 17) is closest to **Databricks Runtime 16.4 LTS** (Scala 2.12 variant).

| Databricks Runtime | Spark | Scala | Java | Python | End of support |
|---|---|---|---|---|---|
| 19 | 4.3.0 (GA on 4.2.0) | 2.13 | 21 | 3.12 | TBD |
| 18 LTS | 4.1.0 | 2.13 | 21 (17 fallback) | 3.12 | Jun 10, 2029 |
| 17.3 LTS | 4.0.0 | 2.13 | 17 | 3.12 | Oct 22, 2028 |
| 16.4 LTS | 3.5.2 | 2.12 / 2.13 | 17 | 3.12 | May 9, 2028 |
| 15.4 LTS | 3.5.0 | 2.12 | 8 | 3.11 | Aug 19, 2027 |
| 14.3 LTS | 3.5.0 | 2.12 | 8 | 3.10 | Feb 1, 2027 |

Source: [Databricks Runtime release notes](https://docs.databricks.com/aws/en/release-notes/runtime/) (as of Dec 2026).

> [!NOTE]
> The `apache/spark` image ships Python 3.10 (Ubuntu 22.04), while the local driver is pinned to Python 3.11.
> The job here only uses DataFrame APIs, but Python UDFs or RDD operations would fail with a version mismatch.


## Getting Started

**1.** Install JDK 17 (earlier versions are deprecated) for Spark 3.5.x with [SDKMan](https://sdkman.io/):
```shell
sdk i java 17.0.18-librca
```

**2.** Install dependencies from pyproject.toml and activate the created virtualenv:
```shell
uv sync && source .venv/bin/activate
```

**3.** (Optional) Install pre-commit:
```shell
brew install pre-commit

# From root folder where `.pre-commit-config.yaml` is located, run:
pre-commit install
```

**4.** Spin up the Spark Cluster with (`GOOGLE_APPLICATION_CREDENTIALS` is required by `compose.yaml`):
```shell
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/gcp_credentials.json
docker compose up -d
```

> [!IMPORTANT]
> The `apache/spark` tag in `compose.yaml` must match the `pyspark==` pin in `pyproject.toml`, or
> `spark-submit` fails with `InvalidClassException`. To upgrade: bump the tag, then the pin, then `uv sync`.


## Spark-submit App

Prerequisites: the cluster above is up, DataHub is reachable at `http://localhost:9090` (override with `DATAHUB_GMS_URL`), and the
command is run from this folder (it uses `$(pwd)/logs/`) with the virtualenv activated:

```shell
spark-submit \
    --master spark://localhost:7077 \
    --driver-java-options "--add-opens=java.base/java.security=ALL-UNNAMED" \
    --conf spark.eventLog.enabled=true \
    --conf spark.eventLog.dir=file://$(pwd)/logs/ \
    --packages io.acryl:acryl-spark-lineage_2.12:1.9.0.3 \
    --jars https://storage.googleapis.com/spark-lib/bigquery/spark-3.5-bigquery-0.46.2.jar \
    spark_openlineage.py
```


## TODO's:
- [x] PEP-517: Packaging and dependency management with `uv`
- [x] Spin up a Spark Cluster in Standalone mode w/ Spark Connect
- [x] Connect a Notebook to a Spark Cluster via Spark Connect (emit events to DataHub)
- [x] `spark-submit` a SparkJob to a Standalone Cluster (emit events to DataHub)
