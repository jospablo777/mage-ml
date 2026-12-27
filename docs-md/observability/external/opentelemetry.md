# Monitoring with OpenTelemetry

## Overview

This guide details how to send traces from a MageML server to an OpenTelemetry Collector.

## Prerequisites

Ensure the following prerequisites are in place before proceeding:
- An OpenTelemetry Collector is set up and configured to receive OTLP data over gRPC.
- The OpenTelemetry packages are installed. They are part of the `all` extra
  (`uv add "mage-ml[all]"`), which the image built from the repository's Dockerfile includes.

## Configuring OpenTelemetry

### Setting environment variables

Set `OTEL_EXPORTER_OTLP_ENDPOINT` to the gRPC endpoint of your OpenTelemetry Collector:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="192.168.1.56:4317"
```

MageML exports traces with the OTLP gRPC exporter over an insecure channel (no TLS), with the
service name `mage-ai-server`. There is no HTTP exporter setting.

### Instrumentation in the application

1. **SQLAlchemy Instrumentation**:
MageML uses the SQLAlchemyInstrumentor from OpenTelemetry to instrument operations on its own database. This generates traces for database interactions.

2. **Tornado Instrumentation**:
To monitor HTTP server operations, MageML uses OpenTelemetry's Tornado instrumentation. This collects data related to HTTP requests and server performance.

### The gateway

When the MageML server runs behind the Rust gateway (`mage-service gateway`), each `/api/`
request (not `/api/statuses`, which the editor polls) is a span named by its resource, such as
`GET /api/pipelines`, and the server's Tornado span continues it, so a trace shows the time in
the gateway and in the server. The gateway sends OTLP over HTTP: since the server's exporter
takes `OTEL_EXPORTER_OTLP_ENDPOINT` as its gRPC endpoint, the gateway sends its spans only to
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` (the collector's HTTP endpoint, such as
`http://collector:4318/v1/traces`), or to `OTEL_EXPORTER_OTLP_ENDPOINT` when
`OTEL_EXPORTER_OTLP_PROTOCOL` is `http/protobuf` or `http/json`.

Exported pipeline services trace their API requests, runs and block attempts the same way;
see [Traces](../../production/pipeline-services.md#traces).

### Pipeline runs and block runs

MageML's own runs are traced too, over OTLP/HTTP: a span `run <pipeline>` per pipeline run,
from its start to its end, and under it a span `block <block>` per attempt of each block run,
with `mage.attempt` and the error of a failed attempt. A run's blocks run in other processes,
so the run's trace and span ids come from the project and the run's id, the same in every
process. Block code gets its attempt's span as `TRACEPARENT` (in named Python workers too),
so spans it makes join the run's trace.

Since the server's exporter takes `OTEL_EXPORTER_OTLP_ENDPOINT` as gRPC, runs are traced when
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` names the collector's HTTP endpoint
(`http://collector:4318/v1/traces`), or when `OTEL_EXPORTER_OTLP_PROTOCOL` is
`http/protobuf`. `OTEL_SERVICE_NAME` (default `mageml-runs`), `OTEL_EXPORTER_OTLP_HEADERS`,
`OTEL_RESOURCE_ATTRIBUTES` and `OTEL_TRACES_SAMPLER=traceidratio` with
`OTEL_TRACES_SAMPLER_ARG` apply. A block run's process waits at most 5 seconds at its end
for its spans to be sent.

With `MAGE_TRACE_URL` set to your tracing UI's address of a trace, with `{trace_id}` where
the id goes (such as `https://jaeger.example/trace/{trace_id}`), a pipeline run's page links
to its trace (Trace of this run).

## Lineage (OpenLineage)

With `OPENLINEAGE_URL` set (a Marquez, DataHub or OpenMetadata endpoint), MageML sends
OpenLineage events of its pipeline runs and block runs, as exported services do
([Lineage](../../production/pipeline-services.md#lineage)):

- each pipeline run is a job named by its pipeline (START, then COMPLETE, FAIL or ABORT when
  cancelled), with a run id derived from the project and the run, so every process names it
  the same way;
- each attempt of a block run is a job `<pipeline>.<block>` with the pipeline run as its
  parent, the upstream blocks' outputs as inputs and its own output as output, with the
  columns of its stored Parquet output and, as a `columnLineage` facet, where each comes
  from in the blocks it reads ([column lineage](../../guides/pipelines/datasets.md#column-lineage):
  a SQL block's from its query, other blocks' verified on the run's outputs up to a million
  rows; `IDENTITY` for a column passed as it is, `TRANSFORMATION` for one made of others);
- a failed attempt carries its error.
- a SQL block also names the database tables it reads and writes, as OpenLineage's naming
  spec does (`postgres://host:port` with `database.schema.table`, `mysql://host:port` with
  `database.table`, ClickHouse, Snowflake, BigQuery and DuckDB likewise), from its query and
  its io_config profile, so a catalog joins MageML's lineage with other tools' lineage of
  the same tables. A block's own output table is its output; with raw SQL, the tables it
  inserts into or creates are.
- a Python block names the files and other datasets it uses with `declare_input` and
  `declare_output`.

```python
from mage_ai.lineage import declare_output

@data_exporter
def export(sales, *args, **kwargs):
    sales.write_parquet('data/sales.parquet')
    declare_output('file', 'data/sales.parquet')
```

The two arguments are the namespace and the name that the other tool gives the dataset, so
its graph continues from the block. A `file` is named by its absolute path. Feast names a
source by its own name in its namespace: `declare_output('feast', 'sales_source')`, with the
namespace of its `openlineage` settings. The calls work the same in Python workers and
exported services, and do nothing without `OPENLINEAGE_URL`.

`OPENLINEAGE_ENDPOINT` (default `api/v1/lineage`), `OPENLINEAGE_API_KEY`,
`OPENLINEAGE_NAMESPACE` (default: the project's folder name) and `OPENLINEAGE_DISABLED`
work as for services. Events go out in order from a background thread; a block run's
process waits at most 5 seconds at its end for its events to be sent.

## Telemetry data collection and analysis

With the environment variable set, restart the server. OpenTelemetry starts collecting traces based on the instrumentation above.

1. **Data Collection**:
MageML sends the collected traces to the OpenTelemetry Collector endpoint. For metrics, see [Prometheus](prometheus.md).

2. **Analyzing Telemetry Data**:
Connect your OpenTelemetry Collector to backend tools that support OpenTelemetry data (like Grafana or Jaeger).
