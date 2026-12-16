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
