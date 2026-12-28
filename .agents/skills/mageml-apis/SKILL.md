---
name: mageml-apis
description: Loads from and sends to HTTP APIs (REST, GraphQL, gRPC, MLflow, Feast) with retries, pagination and secrets. Use when a block calls an API, a webhook starts a run, or a pipeline reads or writes MLflow or Feast.
---

# Load from and send to APIs

An API call fails in ways a database read doesn't: rate limits, pages, tokens that expire,
answers that change between calls. A block that calls one needs timeouts, retries that wait
as the server says, every page read once, and credentials from secrets.

## Use another skill when

| The task | Skill |
| --- | --- |
| Amplitude | `mageml-amplitude` |
| Feast features and MLflow runs from blocks | `mageml-feature-store`, `mageml-track-experiments` |
| Another system starts a pipeline over HTTP | `mageml-triggers` |
| A pipeline that answers HTTP requests | `mageml-export-service` |
| Copy an API into a destination with no code | `mageml-data-integration` |
| Where the token is stored | `mageml-connect-data` |
| Retries and timeouts as pipeline settings | `mageml-configure-pipeline` |

## Pick the tool

| Need | Use |
| --- | --- |
| Many pages, auth, retries, per-run windows | A Python loader (below), R or Rust ([references/rest.md](references/rest.md)) |
| One request, a JSON, CSV or Excel answer, no code | The integration API source (`mageml-data-integration`); it doesn't follow pages |
| Amplitude | `mageml-amplitude` |
| MLflow: runs, model registry, webhooks that start a pipeline | [references/mlflow.md](references/mlflow.md) |
| Feast: online features, training rows, the registry | [references/feast.md](references/feast.md) |
| GraphQL, gRPC, FastAPI services | [references/graphql-grpc-fastapi.md](references/graphql-grpc-fastapi.md) |
| Another system starts a run (webhook) | An API trigger (`mageml-triggers`); `mage openapi` describes it |
| Pipelines answer HTTP requests | An exported service (`mageml-export-service`) |

## A paged loader

```python
import json
import shutil
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from mage_ai.data_preparation.shared.secrets import get_secret_value

BASE_URL = 'https://api.example.com'


def session(token, methods=('GET',)):
    """Retries 429 and 5xx with backoff, waiting as long as Retry-After asks."""
    retry = Retry(
        total=5,
        backoff_factor=1,                        # 0, 2, 4, 8 s between attempts
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=methods,
        respect_retry_after_header=True,
    )
    http = requests.Session()
    http.mount('https://', HTTPAdapter(max_retries=retry))
    http.mount('http://', HTTPAdapter(max_retries=retry))
    http.headers['Authorization'] = f'Bearer {token}'
    return http


@data_loader
def load_orders(**kwargs):
    """Every page of the run's day, landed raw, then parsed. A retried attempt resumes."""
    day = kwargs['day']
    landing = Path('raw/orders') / f'day={day}'
    checkpoint = kwargs['checkpoint']
    page = checkpoint.load('page', 0)
    cursor = checkpoint.load('cursor', None)
    if page == 0:
        shutil.rmtree(landing, ignore_errors=True)   # a new run reads the day again
    landing.mkdir(parents=True, exist_ok=True)

    http = session(get_secret_value('orders_api_token'))
    while page == 0 or cursor:
        response = http.get(
            f'{BASE_URL}/orders',
            params={'day': day, 'page_size': 500, 'cursor': cursor},
            timeout=(5, 60),                     # connect, read
        )
        response.raise_for_status()
        body = response.json()
        (landing / f'page-{page:05d}.json').write_text(json.dumps(body['data']))
        page, cursor = page + 1, body['next_cursor']
        checkpoint.save('page', page)
        checkpoint.save('cursor', cursor)

    rows = [
        row
        for path in sorted(landing.glob('page-*.json'))
        for row in json.loads(path.read_text())
    ]
    return pd.json_normalize(rows)
```

- **Timeouts on every call.** Without one a stuck server holds the block until the block
  timeout, or forever.
- **Retry only what can pass later**: 429, 5xx and dropped connections. A 400, 401, 403 or
  404 fails the same way again; let it fail at once with the server's message.
- **The cursor is saved after its page is on disk**, so a retried attempt
  (`retry_config`, `mageml-configure-pipeline`) or a crash resumes at the next page. The
  checkpoint is removed when the block run completes; the next run starts at page 0.
- **Land raw pages** (`raw/<source>/day=<day>/`): a parsing bug is fixed by rerunning the
  transformer, not by calling the API again. Relative paths are the project's.
- `pd.json_normalize` flattens nested objects to `customer.id` columns; keep lists as
  JSON text or explode them in a transformer (`mageml-transform-data`).
- Pass the day as a typed run variable (`mageml-variables`); backfills run one day each
  (`mageml-backfills-and-partitions`).

Store the token with `printf '%s' "$TOKEN" | mage secrets set <project> orders_api_token`;
never in the block or `io_config.yaml` (`mageml-connect-data`).

## Pagination styles

| The API returns | Next request |
| --- | --- |
| `next_cursor` (opaque) | `cursor=<it>` until it is null |
| A `Link: <...>; rel="next"` header | `response.links['next']['url']` until absent |
| `offset` and `limit` | `offset += limit` until a page is short; fragile if rows are added meanwhile |
| `page=N` and a total | Until `page * size >= total`; same fragility |
| Only `updated_since` | Request by time window and keep the newest `updated_at` read |

Offset and page-number APIs skip or repeat rows when the data changes during the read.
Read by a fixed time window, sort by a stable key, and deduplicate on the record id in a
transformer.

## Rate limits

- `Retry-After` on 429 and 503 is honored by the session above, in seconds or as a date.
- For a quota (N calls a minute), sleep between calls: `time.sleep(60 / N)`. Parallel
  blocks share the quota; limit them with a shared limit (`mageml-configure-pipeline`).
- Read `X-RateLimit-Remaining` when the API sends it, and slow down before it reaches 0.

## Send to an API

```python
import hashlib


@data_exporter
def send_orders(orders, **kwargs):
    """POSTs batches of 1,000 rows; a retried batch is applied once."""
    http = session(get_secret_value('orders_api_token'), methods=('GET', 'POST'))
    url = f'{BASE_URL}/orders'
    for start in range(0, len(orders), 1000):
        body = orders.iloc[start:start + 1000].to_json(orient='records', date_format='iso')
        response = http.post(
            url,
            data=body,
            headers={
                'Content-Type': 'application/json',
                # The same rows to the same URL give the same key, so the server ignores
                # a repeat. Keys are often global to the account: include the target.
                'Idempotency-Key': hashlib.sha256(f'{url}\n{body}'.encode()).hexdigest(),
            },
            timeout=(5, 60),
        )
        response.raise_for_status()
```

- Retry `POST` only with an idempotency key the API honors; without one a timeout after
  the server applied the batch sends it twice. `PUT` and `DELETE` are safe to retry.
- Batch size: the API's documented limit; smaller batches retry less work.
- A 422 lists what the server refused; log it (`response.text`) before failing.

## Check it

```bash
mage run <project> <pipeline> --var day=2026-01-31 --block-uuid load_orders
mage outputs show <project> <pipeline> load_orders
```

Count rows against the API's own total (`X-Total-Count`, a `total` field) for the day,
and run the day twice: the outputs must match.

## Done when

| Claim | Evidence |
| --- | --- |
| Every page was read once | The loader's row count equals the API's total for the window, and the key has no duplicates |
| Calls are bounded | Every request has a `timeout=`, and retries cover only 429, 5xx and dropped connections |
| A rerun gives the same window | The window comes from a run variable (`--var day=`), not from the clock |
| The raw answer is kept | The pages of the run are under `raw/<source>/day=<day>/` before parsing |
| The token is a secret | No key or token is in the block or in `io_config.yaml` as text |
| A send can't double | Each `POST` carries an idempotency key the API honors, or the send is not retried |

## Gotchas

- **`requests` without `timeout=` waits forever.** So does `urllib`.
- **HTTP 200 with an error body**: some APIs answer `{"error": ...}` with 200; check the
  body's shape before trusting it.
- **Retrying inside the block and `retry_config` multiply**: 5 tries in the session times
  3 block retries is 15 calls for one failure. Keep one of them small.
- **A 404 or a 401 is retried like any error.** When it will not go away, end the attempts:
  `raise StopRetrying('...')` (`from mage_ai.retries import StopRetrying`), or `never_retry:
  [404, 401]` in the block's `retry_config`. Keep the retries if you are waiting for a file to
  be published.
- **Tokens that expire**: fetch a new one per run (OAuth client credentials) instead of
  storing a short-lived token as a secret.
- **Big answers**: stream them to the landing file (`stream=True`, `iter_content`) instead
  of `response.json()` in memory.
