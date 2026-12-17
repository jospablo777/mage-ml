---
name: mageml-examples
description: Tries a MageML feature on sample data, with the retail dataset, stream examples and local mocks. Use when someone wants to try a feature without their own data, needs a demo, or a test needs realistic input.
---

# Examples and sample data

MageML ships data and runnable examples, so a feature can be tried without a production
source. Each one writes into a project; use a scratch project for them.

## Use another skill when

| The task | Skill |
| --- | --- |
| Install MageML first | `mageml-setup-project` |
| Build your own pipeline on the sample data | `mageml-build-pipeline` |
| Build your own stream | `mageml-stream-pipeline`, `mageml-kafka` |
| Masked samples of your production data | `mageml-sanitize-data` |
| Find the feature and its skill | `mageml-concepts` |
| Amplitude without an account | `mageml-amplitude` |

## Batch: the retail shop

```bash
mage init shop_lab
mage examples retail shop_lab      # customers and a year of orders, Parquet, in shop_lab/data/shop
```

The retail tutorials build the same pipeline in each language: Python, R, Rust and SQL
(`docs-md/getting-started/retail-*.md`); the polyglot tutorial mixes them.

## Streams

```bash
mage examples streams                       # what there is
mage examples stream orders shop_lab        # writes orders_stream with its files and a sample
mage examples generate orders --rate 50 --seconds 60   # synthetic messages to its source
```

| Example | Teaches |
| --- | --- |
| `orders` | Parsing and validating, dead letters, replay after a fix |
| `iot` | A NATS JetStream source, branches, a sink on each |
| `payments` | A model loaded once per worker, scoring each batch |
| `clickstream` | Upserts by event id: replays write nothing twice |
| `cdc` | PostgreSQL changes to Kafka, transactions kept whole |
| `files` | New files read once, rows and positions committed together |
| `webhooks` | An HTTP source with idempotency keys |
| `multilang` | Python and Rust blocks in one stream |

They need their source running (Kafka, NATS, PostgreSQL); `generate` takes `--bootstrap`
for Kafka. Running and scaling them: `mageml-stream-pipeline`, `mageml-operate-stream`.

## Local mocks

| Mock | Command | For |
| --- | --- | --- |
| Amplitude | `mage examples amplitude-server` (port 18765, keys `test-api-key` and `test-secret-key`) | The Export, Dashboard REST, Taxonomy, Annotations, Cohorts and Batch Event APIs (`mageml-amplitude`) |
| Amplitude's Kafka destination | `mage examples amplitude-kafka` | Events as Amplitude's Confluent destination writes them |
| Amplitude's webhooks | `mage examples amplitude-webhook` | Events as Amplitude's Webhook destination sends them |

## Tutorials by goal

| Goal | Tutorial (`docs-md/`) |
| --- | --- |
| First pipeline | `getting-started/setup.md`, then a retail tutorial |
| A model served over HTTP | `getting-started/inference-service.md` |
| A pipeline to production | `getting-started/pipeline-to-production.md` |
| Typed run variables | `getting-started/runtime-variable.md` |
| Train and track a model | `guides/train/train-model.md` |

## Done when

| Claim | Evidence |
| --- | --- |
| The sample data is there | `mage examples retail <project>` wrote the Parquet files under the project's `data/` |
| A pipeline runs on it | `mage run <project> <pipeline>` exits 0, and `mage outputs show` prints rows |
| The feature was seen working | You ran the feature on the sample and read its output, before using it on real data |
| It stays out of production | The lab project has its own folder and data folder; mocks listen on this machine only |

## Gotchas

- **Examples write files and pipelines**: run them in a scratch project, not one in use.
- **`generate` writes to the source**: point it at a development broker.
- **Scratch servers**: start them with `DISABLE_AUTO_BROWSER_OPEN=1` and their own
  `MAGE_DATA_DIR` and `MAGE_DATABASE_CONNECTION_URL`, so they share nothing with a real one.
