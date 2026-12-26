# Quarantine bad rows with a data contract

*Drop the rows that break a data contract's rules to a quarantine file, warn on others, and let the pipeline go on with the rows that pass.*

You load six orders, two of them broken: a negative amount and an email that is no email.
A data contract drops those two rows to a quarantine file, warns about an unexpected
country, and the exporter gets the four rows that pass. It takes about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`).

## 1. Make the project and the contract

```bash
mage init quality_demo
cd quality_demo
mkdir contracts
```

Save the contract as `contracts/orders.yaml`:

```yaml
on_violation: warn
columns:
  order_id: {type: integer, nullable: false, on_violation: fail}
  amount: {type: float, min: 0, on_violation: drop}
  email: {type: string, pattern: '[^@]+@[^@]+', on_violation: drop}
  country: {type: string, values: [CR, US, DE]}
```

Every rule warns unless it says otherwise. A missing `order_id` fails the block, and the
rows with a negative amount or a bad email are dropped.

## 2. Build the pipeline

Start MageML (`mage start .`) and create a **Standard (batch)** pipeline named
`orders_quality` with two Python blocks.

A data loader, `load_orders`:

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_orders(*args, **kwargs):
    return pd.DataFrame({
        'order_id': [1, 2, 3, 4, 5, 6],
        'amount': [12.5, -3.0, 40.0, 7.25, 18.0, 9.9],
        'email': ['a@shop.io', 'b@shop.io', 'not-an-email', 'd@shop.io', 'e@shop.io',
                  'f@shop.io'],
        'country': ['CR', 'US', 'DE', 'FR', 'CR', 'US'],
    })
```

A data exporter after it, `export_orders`:

```python
if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def export_orders(orders, *args, **kwargs):
    print(f'Exported {len(orders)} orders')
```

In `load_orders`'s **Block settings**, choose `orders` under **Data contract** and keep
**Fail the block**.

## 3. Run it

```bash
mage run . orders_quality
```

The output has the contract's result after `load_orders`, and the exporter's line:

```text
Contract orders on output_0: passed with 1 warning (4 rows checked; 2 rows that broke drop rules went to quarantine).
- country has values outside its allowed values (1 of 4 rows) (warning); values: FR; rows: 1
Exported 4 orders
```

The exporter got four orders. The warning's row position (from 0) counts the rows kept.

## 4. Look at the quarantine

The dropped rows are in a Parquet file with the pipeline's variables, with the rules each
row broke:

```python
import glob
import os

import pandas as pd

data = os.environ.get('MAGE_DATA_DIR') or os.path.expanduser('~/.mage_data')
files = glob.glob(f'{data}/**/.quarantine/**/*.parquet', recursive=True, include_hidden=True)
# One small file: no threads, which can abort a script that ends right after a read.
moved = pd.read_parquet(max(files, key=os.path.getmtime), use_threads=False)
print(moved[['order_id', 'amount', 'email', '_broken_rules']].to_string(index=False))
```

```text
 order_id  amount        email _broken_rules
        2    -3.0    b@shop.io    amount.min
        3    40.0 not-an-email email.pattern
```

Fix the source, or load these rows again once fixed. The contract report
(`.contract_reports/`) has the counts and the quarantine file's path.

## What happened

- The contract was checked after `load_orders` stored its output. The rows breaking drop
  rules left the stored output first, then the other rules were checked on the four rows
  kept.
- The country rule warns, so the run went on. A missing `order_id` would have failed the
  block and stopped the exporter.

[Data contracts](data-contracts.md#warn-or-drop-rows) has every rule and
action.
