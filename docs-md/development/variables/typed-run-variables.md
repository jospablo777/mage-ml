# Typed run variables

*Declare the type of each run variable; runs with a missing or wrong value are refused before they start, and API triggers get an OpenAPI description.*

A pipeline can declare the type of each of its run variables. A run with a missing or
wrong value is refused before any block runs, and the reason names each variable. Values
sent as text (`"3"`, `"true"`, `"2026-12-01"`) reach blocks as their type.

## Declare the types

In the pipeline's **Settings**, under **Run variables**, choose each variable's type,
whether it is required, its limits and a description. **Add variable** declares one with
no default (a value each run must bring). The pipeline's `metadata.yaml` then has:

```yaml
variables:            # the defaults, as before
  top: 10
variable_types:
  region:
    type: choice
    values: [eu, us]
    required: true
    description: Sales region.
  day: {type: date, required: true}
  top: {type: integer, min: 1, max: 50}
  note: string        # the type alone
```

Variables without a type pass as before, unchecked.

| Type | Takes | Options | Blocks get |
| --- | --- | --- | --- |
| `string` | any text | `pattern` (the whole value matches), `min_length`, `max_length` | `str` |
| `integer` | `3`, `"3"`, `3.0` | `min`, `max` | `int` |
| `number` | `2.5`, `"2.5"` | `min`, `max` | `int` or `float` |
| `boolean` | `true`, `"yes"`, `"0"`, `"off"` | | `bool` |
| `date` | `"2026-12-01"` | | `"2026-12-01"` |
| `datetime` | ISO 8601, `"2026-12-01T10:00:00Z"` | | ISO string, `"2026-12-01T10:00:00+00:00"` |
| `choice` | one of `values` | `values` (required) | the value as declared |
| `list` | a list, `"[1, 2]"` or `"a, b"` | `items`: a scalar type above | `list` |
| `json` | an object or a list, or its JSON text | | `dict` or `list` |

Every type takes `required` (default `false`) and `description` (shown in run forms).
Dates stay ISO strings, so Python, R, SQL and Rust blocks read them the same way. An
empty value counts as not set.

## Where values are checked

A run's variables are the pipeline's defaults, then its trigger's, then the run's own.

| Where | When | A wrong value |
| --- | --- | --- |
| **Run@once** form | as you type | named under its input; **Run now** stays off |
| Trigger and backfill forms | as you type, and on save | named; the save is refused |
| API triggers | on each call | refused: `{"error": {"code": 400, "message": ...}}` |
| `POST /api/pipeline_schedules/<id>/pipeline_runs`, `trigger_pipeline()` | before the run is created | refused with every problem |
| An exported service: its API (`POST /v1/pipelines/<pipeline>/runs`, `mage service call`), `run --var`, after-run triggers and schedules | before the run is created | refused (`400` from the API) with every problem; text becomes its type. Before 0.9.3 services took any value |
| `mage run --var` | before any block runs | the problems, exit code 2 |
| Schedules, backfills | when the run starts | the run fails before any block; the reason is in its log and in `metrics.variables_error` |
| Global variables in the editor | on save | refused; a good value is saved typed |

A schedule's runs get nothing from a caller, so a time trigger must have every required
variable when it is saved. API and event triggers may leave them to their callers.

The message names each problem:

```text
Variable region (choice): 'asia' is not one of eu, us. Variable day is required.
```

## OpenAPI for API triggers

Each pipeline has an OpenAPI 3.1 description of its API triggers: one path per trigger,
the body's variables typed with their limits, defaults and descriptions. Tokens are not
in it; send yours as a bearer token.

- `GET /api/pipeline_openapis/<pipeline uuid>` (viewers and up) returns it under
  `pipeline_openapi.document`.
- `mage openapi <project> <pipeline> [--output file] [--server-url url]` prints or writes
  it, to generate a client or check it into the caller's repository.

A trigger's own variables become defaults in its path, and required variables it sets are
no longer required of callers.

[Check a report's run variables](../../guides/pipelines/typed-run-variables.md) walks through a
pipeline with typed variables.
