# Mask personal data for viewers

*Tag a dataset's email column as personal and see it masked for a viewer in ColumnAtlas, previews and downloads, and as it is for an editor.*

You load customers in a pipeline, register the output as a dataset with its email column
tagged `pii`, and read it as a viewer and as an editor. It takes about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`). Make a project:

```bash
mage init crm
```

Start it with sign-in on, so roles apply:

```bash
REQUIRE_USER_AUTHENTICATION=1 mage start crm
```

## 1. Load the customers

Create a **Standard (batch)** pipeline named `customers_daily` with one Python data loader,
`load_customers`:

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_customers(*args, **kwargs):
    return pd.DataFrame({
        'name': ['Ana Mora', 'Bo Chen', 'Carla Ruiz'],
        'email': ['ana@example.com', 'bo@example.com', 'carla@example.com'],
        'country': ['CR', 'MX', 'CR'],
    })
```

Run the pipeline once, so the dataset has published data:

```bash
mage run crm customers_daily
```

## 2. Register it, with email tagged

In `crm`, next to `metadata.yaml`, create `datasets.yaml`:

```yaml
datasets:
  - id: customers
    name: Customers
    pipeline: customers_daily
    block: load_customers
    columns:
      email: [pii]
```

Open **Datasets**, then **customers**. Under **Columns**, `email` shows
`pii (editor and up read it)`. `name` is untagged and shows `Looks personal (its name)`
with **Tag pii**: click it to tag it too, or leave it.

## 3. Read it as a viewer

In **Settings**, **Users**, add a user with the **Viewer** role, and sign in as that user
in a private window. Then:

- **Datasets**, **customers**: `email` shows `masked for you`.
- The dataset's output in ColumnAtlas: the `email` column shows `***` in every row and
  a `masked` mark; its summary shows 3 rows, 0 missing and 3 distinct, without values;
  the filter list does not offer it.
- The pipeline's block output, and its CSV download: `***` in `email`, the other columns
  as they are.

## 4. Read it as an editor

Back in your own window (an owner, or a user with the Editor role): the same pages show
the emails. Editors run blocks and read the data anyway; `pii` hides it from viewers.

To hide the emails from editors on these pages too, add to the top of `datasets.yaml`:

```yaml
tags:
  pii:
    readers: admin
```

## Next

- [Column tags and masking](column-governance.md): every place values are
  masked, log redaction, your own tags, and what masking is not.
- [Datasets](datasets.md): freshness, checks and lineage of a dataset.
