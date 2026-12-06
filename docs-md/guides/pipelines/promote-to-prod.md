# Promote a pipeline to prod

*Two projects on one machine, dev and prod: a pipeline promoted from dev, reviewed and approved in prod, then changed, promoted again and rolled back.*

You make a pipeline in a dev project, promote it to a prod project, approve it there, then
promote a change and roll it back. It takes about ten minutes, on one machine.

## Before you start

MageML installed (`uv pip install mage-ml`). Make the two projects side by side:

```bash
mage init dev_shop
mage init prod_shop
```

## 1. Tell dev where prod is

In `dev_shop`, next to its `metadata.yaml`, create `environments.yaml`:

```yaml
environments:
  prod:
    path: ../prod_shop
```

## 2. Make the pipeline in dev

Start the dev project (`mage start dev_shop`) and create a **Standard (batch)** pipeline
named `daily_totals` with one Python data loader, `load_totals`:

```python
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_totals(*args, **kwargs):
    return {'orders': 120, 'revenue': 3400.0}
```

## 3. Promote it

From the command line (or **Promotions**, **Promote a pipeline from this project**):

```bash
mage promote dev_shop daily_totals --to prod --note "first version"
```

It arrives in prod and waits there:

```text
<id>  daily_totals  pending  from dev_shop by <you>  (3 added)
Waits for an approval in prod: mage promotions <project> <id> --approve
```

The three files are the pipeline's `metadata.yaml`, its `__init__.py` and the block.

## 4. Review and approve it in prod

```bash
mage promotions prod_shop
```

lists it. Show it with its diff, then approve it with its `<id>`:

```bash
mage promotions prod_shop <id> --diff
mage promotions prod_shop <id> --approve --comment "first version"
```

prod_shop now has `daily_totals`. Start it (`mage start prod_shop --port 6790`): the
pipeline is there, and **Promotions** shows the promotion as applied.

## 5. Promote a change and roll it back

In dev, change the loader to count returns too:

```python
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_totals(*args, **kwargs):
    return {'orders': 120, 'returns': 4, 'revenue': 3400.0}
```

and promote again:

```bash
mage promote dev_shop daily_totals --to prod --note "count returns"
```

The diff in prod shows the one line:

```text
-    return {'orders': 120, 'revenue': 3400.0}
+    return {'orders': 120, 'returns': 4, 'revenue': 3400.0}
```

Approve it, then roll it back with its `<id>`:

```bash
mage promotions prod_shop <id> --approve
mage promotions prod_shop <id> --rollback
```

prod's loader is back to the first version. An older promotion rolls back only after the
newer one, and a roll back is refused when someone edited the files in prod after it was
applied.

## Next

- Another server as an environment (`url`, `api_key`, `token`) and the receiving project's
  `require_approval`: [Promotions between environments](promotions.md).
- What a change does to the data, before it ships:
  [change previews](change-previews.md).
