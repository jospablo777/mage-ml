# Approve a price load

*A pipeline that waits for a person to approve the new prices before it publishes them, approved from the command line.*

A pipeline loads new prices, then waits for someone to approve them before it publishes
them. You approve the run from the command line and see the record it keeps. It takes
about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`), started on a project: `mage init prices_demo`,
`mage start prices_demo`.

## 1. Build the pipeline

Create a **Standard (batch)** pipeline named `update_prices` with two Python blocks.

A data loader, `load_prices`:

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_prices(*args, **kwargs):
    return pd.DataFrame({'sku': ['A-1', 'B-2', 'C-3'], 'price': [9.5, 14.0, 3.25]})
```

A data exporter after it, `publish_prices`, that writes the prices where the shop reads
them:

```python
from pathlib import Path

from mage_ai.settings.repo import get_repo_path

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def publish_prices(prices, *args, **kwargs):
    prices.to_csv(Path(get_repo_path()) / 'published_prices.csv', index=False)
    print(f'Published {len(prices)} prices')
```

## 2. Ask for an approval

In `publish_prices`'s **Block settings**, check **Wait for an approval before this block
runs** and write the message. The pipeline's `metadata.yaml` then has:

```yaml
approval:
  message: Publish the new prices?
  timeout: 24h
  on_timeout: reject
```

## 3. Run it

On the pipeline's **Triggers** page, click **Run@once**. `load_prices` runs; then the run
waits. Its page lists `publish_prices` under **Waiting for approval**, with **Approve**
and **Reject**, and `published_prices.csv` does not exist yet.

In a terminal, list what waits:

```bash
mage approvals prices_demo
```

```text
2: update_prices run 1, block publish_prices, since 2026-12-03T10:00:12+00:00: Publish the new prices?
```

The first number is the block run's id. Approve it:

```bash
mage approve prices_demo 2 --comment "checked against the supplier list"
```

```text
Block run 2 approved by ana.
```

The name is your user. `publish_prices` runs, its log has `Published 3 prices`, and the
run completes. Your ids and times differ.

## 4. Look at the record

A decided block run can't be decided again; asking shows who decided:

```bash
mage approve prices_demo 2 --reject
```

```text
Block run 2 does not wait for an approval (it was approved by ana).
```

The decision, its time and the comment stay in the block run's metrics, under
`approval`.

Run the pipeline again and reject the new block run with `mage approve prices_demo <id>
--reject --comment "wrong currency"`: `publish_prices` fails, the run fails, and the file
keeps the prices of the first run.

## What happened

- The run reached `publish_prices` with its upstream block done and asked for an
  approval instead of starting it. Notifications set for the pipeline went out with the
  message.
- `mage approve` recorded who decided, when and why, and the next scheduler pass started
  the block.
- Without a decision in 24 hours, the run would have failed (`on_timeout: reject`).

[Approval steps](approval-steps.md) has every setting and the API.
