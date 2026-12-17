# Data observability patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 10. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Flow Interruption Detector | Notice when data stops arriving | Monitors' `freshness` (newest timestamp's age) and `rows.min`; dataset freshness with `max_age`; `mage health` for runs that stopped; stream lag | Thresholds that fire too often get ignored; account for quiet periods |
| Skew Detector | Notice an output much bigger or smaller than usual | Monitors' `rows.max_change` against a baseline (`baseline: previous` or `rolling: 7`); drift per column | Seasonality: compare with the same weekday or period |
| Lag Detector | Notice consumers falling behind producers | Stream lag in the Run tab and `/metrics`; Kafka consumer-group lag in Check connections | Skewed partitions make one consumer lag alone |
| SLA Misses Detector | Notice when data isn't ready by its deadline | Trigger SLA and landing time settings (`mageml-triggers`); notifications on failure and SLA (`mageml-monitor-and-alert`) | Event-time SLAs need late-data handling |
| Dataset Tracker | Know which datasets feed which | Registered datasets (`datasets.yaml`): reads and read-by through pipelines and their dependencies | Only what is registered is tracked |
| Fine-Grained Tracker | Know where each column comes from | Datasets' column lineage, from the block's query or the run's data | Custom code can hide lineage; keep transformations in readable blocks |

## Decisions and traps

- **A threshold that cries wolf gets muted.** "At least one row per minute" is easy and
  wrong for a source that is quiet at night. Derive thresholds from the same hour or
  weekday in the past, and expect the campaign day that breaks them: an alert needs a way
  to be acknowledged (`mage monitor-silence`).
- **A table's "last modified" is not "new data".** Compaction, a schema change or a vacuum
  touches a table without adding rows. Measure freshness on the data's own timestamp.
- **Compare like with like.** Volume against yesterday fails every Monday; against the
  same weekday or a rolling week it holds. Seasons, month ends and launches need known
  exceptions, which come from talking to the people who cause them.
- **One lagging partition is not a slow consumer.** The maximum lag points at the consumer;
  if one partition holds most of the data, the cause is how the producer spreads keys.
  Look at lag per partition before scaling the consumer.
- **Two deadlines.** How long the pipeline took (processing time) is yours to keep. How old
  the data is when it lands (event time) also depends on producers that deliver late.
  Track both and promise the first.
- **Lineage sees declared steps, not custom code.** A transformation written as opaque
  code hides where a column came from. Readable blocks, SQL where it fits, and registered
  datasets keep lineage true; lineage that isn't updated when the code changes misleads.
