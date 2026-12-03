# Find where a run's time goes

*Read a run's timeline: how long each block waited for the scheduler, sat in the queue for a worker and ran, on the run page, the command line and Prometheus.*

A run took longer than its blocks did. Its timeline says where the rest went: each
block's time waiting for the scheduler, queued for a worker and running. Here a block
waits for an approval, and the timeline shows it. It takes about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`), started on a project with Prometheus
metrics on: `mage init prices_demo`, `ENABLE_PROMETHEUS=true mage start prices_demo`.

## 1. Build the pipeline

Create a **Standard (batch)** pipeline named `nightly_prices` with two Python blocks.

A data loader, `load_prices`, that takes a second:

```python
import time

import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_prices(*args, **kwargs):
    time.sleep(1)
    return pd.DataFrame({'sku': ['A-1', 'B-2'], 'price': [9.5, 14.0]})
```

A data exporter after it, `publish_prices`:

```python
if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def publish_prices(prices, *args, **kwargs):
    print(f'Published {len(prices)} prices')
```

In `publish_prices`'s **Block settings**, check **Wait for an approval before this block
runs** ([Approval steps](approval-steps.md)).

## 2. Run it and approve late

On the **Triggers** page, click **Run@once**. `load_prices` runs, then the run waits.
After half a minute or so, approve it:

```bash
mage approvals prices_demo
mage approve prices_demo <block run id>
```

## 3. The run page

Open the run. Under the block runs, the timeline's title states where the time went:

```text
Blocks waited longer than they ran: 38.5 s waiting, 1.2 s running; publish_prices waited longest
```

Each block has a bar from when it could start (its upstream blocks were done) to when it
ended: blue while the scheduler held it, orange while it was queued for a worker, aqua
while it ran. `publish_prices` is blue for the half minute it waited for you. Hover a bar
for its times; the table under the chart has them all, with what the block waited for.

## 4. The command line

The same timeline, with the run's id from its page:

```bash
mage run-timeline prices_demo 1
```

```text
Run 1 of nightly_prices: completed, 40.3 s; started 0.4 s after it was created; blocks waited 38.1 s, queued 0.4 s, ran 1.2 s; no block ran for 39.1 s.
block           status              waited    queued       ran
load_prices     completed            0.0 s     0.2 s     1.1 s
publish_prices  completed           38.1 s     0.2 s     0.1 s  waited for approval (approved by ana)
```

`--json` prints every timestamp. Your times differ.

## 5. Prometheus

The metrics route has how long block runs waited for a worker and ran in the last hour:

```bash
curl -s localhost:6789/metrics | grep 'mage_block_run_run_seconds{.*load_prices'
```

```text
mage_block_run_run_seconds{block="load_prices",pipeline="nightly_prices",quantile="0.5"} 1.1
mage_block_run_run_seconds{block="load_prices",pipeline="nightly_prices",quantile="0.95"} 1.1
mage_block_run_run_seconds{block="load_prices",pipeline="nightly_prices",quantile="1"} 1.1
```

`mage_block_run_oldest_queued_seconds` rises when workers fall behind; alert on it.

## What happened

- The scheduler recorded when it queued each block run; the timeline put that next to
  when its upstream blocks ended, when it started and when it ended.
- `publish_prices` was ready after `load_prices` but waited for the approval: that wait is
  scheduler time, not run time, and the timeline names its reason.

[Prometheus](../../observability/external/prometheus.md#queues-and-wait-times) lists every queue
metric.
