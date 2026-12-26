---
name: mageml-spark
description: Uses a Spark cluster from MageML over Spark Connect, for batch blocks and for streams on Structured Streaming. Use when data needs Spark, a team already runs Spark, or a streaming pipeline must run on Spark.
---

# Spark with MageML

MageML talks to Spark through **Spark Connect** (`sc://host:15002`): the cluster does the
work, and a block or stream runner is a thin client. Use the client version of the server's
Spark (4.1 for Iceberg and Delta together).

**Keep PySpark out of MageML's own environment**: there it turns on legacy Spark pages that
start a local Spark, and MLflow and Great Expectations look for a Spark session when they
find `pyspark`. Put it in a Python worker, or add it for one command:

| Where | How |
| --- | --- |
| Batch blocks, every run | A Python worker with `pyspark[connect]` (`mageml-python-workers`) |
| One command | `uv run --with "pyspark[connect]==4.1.4" mage ...` |
| Streams in their own container | `mage export spark-stream` (needs only `pyspark-client` and `pyarrow`) |

## Use another skill when

| The task | Skill |
| --- | --- |
| Streams on MageML's own engine, without a cluster | `mageml-stream-pipeline` |
| Polars or DuckDB on one machine instead of a cluster | `mageml-polars`, `mageml-duckdb` |
| The worker that holds PySpark | `mageml-python-workers` |
| Delta and Iceberg tables | `mageml-data-lake` |
| A heavy block as a Kubernetes or cloud job | `mageml-heavy-compute` |
| Kafka settings for the stream | `mageml-kafka` |

## Batch: a block that queries Spark

```bash
mage workers new spark --label "Spark Connect" --no-prepare -p <project>
# python_workers/spark/pyproject.toml: dependencies = ["pyspark[connect]==4.1.4", "pyarrow"]
uv lock --project <project>/python_workers/spark
mage workers prepare spark -p <project>
mage workers assign spark <pipeline> --blocks spark_counts -p <project>
```

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@data_loader
def spark_counts(*args, **kwargs):
    """Orders per day, computed on the cluster; only the result comes back."""
    spark = SparkSession.builder.remote(kwargs['spark_remote']).getOrCreate()
    return (
        spark.read.parquet('s3a://lake/orders/')
        .groupBy(F.to_date('ordered_at').alias('day'))
        .agg(F.count('*').alias('orders'), F.sum('amount').alias('amount'))
        .orderBy('day')
        .toArrow()
    )
```

- **Bring back results, not tables**: aggregate on Spark and return `toArrow()`; the next
  block gets it as Arrow, Polars or pandas. A `collect()` of a large table fills the
  block's memory.
- **Write big outputs from Spark** (`.write.parquet(...)`, Iceberg or Delta tables) and
  pass the path on, not the rows.
- `spark_remote` as a variable lets dev and prod point at different clusters
  (`mageml-variables`).

## Streams on Spark

A streaming pipeline (Kafka source, Python stream blocks, Kafka, Iceberg or Delta sinks,
windows, keyed state) can run on Spark Structured Streaming instead of MageML's engine,
with the same blocks:

```bash
uv run --with "pyspark[connect]==4.1.4" mage spark-stream <project> orders_stream \
  --remote sc://spark.example.com:15002 \
  --checkpoint s3a://lake/checkpoints/orders_stream \
  --env KAFKA_BOOTSTRAP=kafka.internal:9092 --check      # says what can't run, then stops
```

Without `--check` it starts the query and prints `batch N: rows in, rates, rows out`;
Ctrl-C stops it and the next start continues from the checkpoint. To run it without
MageML: `mage export spark-stream <project> orders_stream ./out` (a Dockerfile and
runner), or a service with `engine: spark` deployed with `mage service deploy`
(`mageml-export-service`, `mageml-operate-service`).

| Runs on Spark | Runs on the engine only |
| --- | --- |
| Kafka source and sinks, Python blocks, keyed state, a window as the last block, Iceberg and Delta sinks, dead letters to Kafka | Other sources and sinks, SQL, R and Rust stream blocks, exactly-once delivery, a Kafka sink's `key`, `stop_after_refused`, broadcast values |

## Done when

| Claim | Evidence |
| --- | --- |
| The worker reaches the cluster | A block that runs `spark.sql("SELECT 1")` through the worker passes |
| PySpark is only in its worker | `mage workers list -p <project>` shows the Spark worker prepared, and MageML's own environment has no `pyspark` |
| Only results come back | The block returns an aggregate (`toArrow()`), and large outputs are written from Spark |
| The stream's position is durable | Its checkpoint is in object storage, and a restart continues without rereading or skipping |
| Python versions match | The cluster's Python workers run the client's Python version (3.12) |

## Gotchas

- **The checkpoint is the stream's position**: it must be durable (object storage, not a
  container's disk) and one per pipeline. A new checkpoint starts from the earliest offsets.
- **One watermark per query** on Spark, against one per partition on the engine: with
  partitions far apart in time, Spark drops events as late that the engine would count.
- **Spark's Python workers need the client's Python version** (3.12 for MageML); a mismatch
  fails the first batch.
- **Spark Connect isn't the whole PySpark API**: RDDs and `SparkContext` aren't there. Use
  DataFrames.
- dbt on Spark: the dbt adapter (`mageml-dbt`). Legacy `kwargs['spark']` sessions and the
  `pyspark` pipeline type come from upstream Mage and need PySpark next to MageML.
