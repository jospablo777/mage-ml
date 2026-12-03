# Check a report's run variables

*Declare a report pipeline's run variables with types, see wrong values refused in the run form, the command line and an API trigger, and get the trigger's OpenAPI description.*

A report pipeline takes a region, a day and how many products to list. You declare their
types, then see a wrong value refused before the pipeline runs: in the run form, on the
command line and through an API trigger. It takes about ten minutes.

## Before you start

MageML installed (`uv pip install mage-ml`), started on a project: `mage init report_demo`,
`mage start report_demo`.

## 1. Build the pipeline

Create a **Standard (batch)** pipeline named `sales_report` with one Python data loader,
`top_products`:

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def top_products(*args, **kwargs):
    top = kwargs['top']
    print(f"Top {top} products in {kwargs['region']} on {kwargs['day']}")
    return pd.DataFrame({'rank': range(1, top + 1)})
```

`range(1, top + 1)` needs a whole number: a `top` that arrives as the text `"3"` would fail
here, in the middle of a run.

## 2. Declare the variables

Add a global variable `top` with the value `10` (the **Variables** tab next to the
editor). Then, in the pipeline's **Settings** under **Run variables**:

- `top`: type `integer`, limits `1` and `50`.
- **Add variable** `region`: type `choice`, values `eu, us`, required, description
  `Sales region.`
- **Add variable** `day`: type `date`, required.

Click **Save pipeline settings**. The pipeline's `metadata.yaml` now has:

```yaml
variables:
  top: 10
variable_types:
  day: {type: date, required: true}
  region: {type: choice, values: [eu, us], required: true, description: Sales region.}
  top: {type: integer, min: 1, max: 50}
```

## 3. The run form

On the **Triggers** page, click **Run@once**. The form lists `day` with a date picker,
`region` with a list of `eu` and `us`, and `top` with `10`. **Run now** stays off, and
the form says why:

```text
Variable day is required. Variable region is required.
```

Choose a day and a region, set `top` to `80`: the form names it under its input
(`80 is more than 50.`). Set it to `3` and click **Run now**: the block's log has
`Top 3 products in eu on 2026-12-01`, with your day.

## 4. The command line

A wrong region:

```bash
mage run report_demo sales_report --var region=asia --var day=2026-12-01
```

```text
Variable region (choice): 'asia' is not one of eu, us.
```

The command exits with code 2 and no block runs. With a good one:

```bash
mage run report_demo sales_report --var region=us --var day=2026-12-01 --var top=3
```

```text
Top 3 products in us on 2026-12-01
```

## 5. An API trigger and its OpenAPI description

On the **Triggers** page, create a trigger of type **API** and keep its token. Write the
trigger's OpenAPI description:

```bash
mage openapi report_demo sales_report --output sales_report.openapi.json
```

```text
Wrote sales_report.openapi.json: 1 API trigger.
```

The file describes the trigger's path, with `region` as an enum of `eu` and `us`, `day`
as a date, `top` between 1 and 50 with its default, and `day` and `region` required. A
client generator (`openapi-generator`, `openapi-python-client`) builds a typed client
from it. The server serves the same document at `/api/pipeline_openapis/sales_report`.

Call the trigger with a wrong body, your trigger's id and token in the URL and header:

```bash
curl -s -X POST http://localhost:6789/api/pipeline_schedules/1/api_trigger \
  -H "Authorization: Bearer <token>" -H "Content-Type: application/json" \
  -d '{"pipeline_run": {"variables": {"region": "us", "day": "12/01/2026", "top": "0"}}}'
```

No run starts. The response's `error.message` names both problems:

```text
Variable day (date): '12/01/2026' is not a date (YYYY-MM-DD). Variable top (integer): '0' is less than 1.
```

With `"day": "2026-12-01", "top": "5"` the run starts, and the block gets `top` as the
number 5.

## What happened

- Every way in checked the same declaration before a block ran, and named each wrong
  value.
- Values sent as text became their type: `top` reached the block as an integer.
- Scheduled runs are checked when they start: a schedule whose variables went wrong
  fails its run before any block, with the same message in the log.

[Typed run variables](../../development/variables/typed-run-variables.md) has every type and
option.
