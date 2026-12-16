# REST in R and Rust, and the harder cases

## R: httr2

httr2 is in every R environment `mage r init` makes. `req_retry()` retries 429 and 503,
waiting as `Retry-After` says; `req_perform_iterative()` follows the pages.

```r
suppressPackageStartupMessages({
  library(tidyverse)
  library(httr2)
})

#* @data_loader
load_orders <- function(...) {
  day <- variable("day")
  responses <- request("https://api.example.com/orders") |>
    req_url_query(day = day, page_size = 500) |>
    req_auth_bearer_token(get_secret_value("orders_api_token")) |>
    req_timeout(60) |>
    req_retry(max_tries = 5) |>
    req_perform_iterative(
      next_req = iterate_with_cursor(
        "cursor",
        resp_param_value = \(resp) resp_body_json(resp)$next_cursor
      ),
      max_reqs = Inf
    )
  responses |>
    resps_data(\(resp) {
      # Integers above 2^53 come as text; as numbers they would be rounded.
      resp_body_json(resp, simplifyVector = TRUE, bigint_as_char = TRUE)$data
    }) |>
    as_tibble()
}
```

- `get_secret_value("name")` gets only secrets named as text in the block's code; MageML
  reads the code to pass them.
- `req_perform_iterative()` keeps every response in memory. For many pages, write each
  page's body to a landing file in the `next_req` loop, or use the Python loader.
- An error status fails the block with the server's status; `req_error(is_error = ...)`
  changes which statuses are errors.

## Rust: ureq

`ureq` is in the project's Cargo workspace. Put the token in the block's io_config
profile, which MageML fills in at run time: `ORDERS_API_TOKEN: "{{ mage_secret_var('orders_api_token') }}"`,
and set `data_provider_profile` in the block's settings.

```rust
use std::thread;
use std::time::Duration;

use mage::prelude::*;

const BASE_URL: &str = "https://api.example.com";

/// GETs a page, retrying 429 and 5xx as Retry-After asks, or after 1, 2, 4, 8 s.
fn get_page(agent: &ureq::Agent, token: &str, query: &[(&str, &str)]) -> Result<Value> {
    let url = format!("{BASE_URL}/orders");
    for attempt in 0..5 {
        let mut response = agent
            .get(&url)
            .header("Authorization", &format!("Bearer {token}"))
            .query_pairs(query.iter().copied())
            .call()
            .with_context(|| format!("GET {url}"))?;
        let status = response.status().as_u16();
        if status == 429 || status >= 500 {
            let wait = response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok()?.parse().ok())
                .unwrap_or(1 << attempt);
            thread::sleep(Duration::from_secs(wait));
            continue;
        }
        let body = response.body_mut().read_to_string()?;
        ensure!(status < 400, "GET {url} answered {status}: {body}");
        return serde_json::from_str(&body).context("The answer is not JSON");
    }
    bail!("GET {url} still failed after 5 attempts")
}

fn load_data(vars: Vars) -> Result<DataFrame> {
    let day: String = vars.get("day")?;
    let token = mage::profile::settings()?
        .remove("ORDERS_API_TOKEN")
        .context("The profile has no ORDERS_API_TOKEN")?;
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(60)))
        .http_status_as_error(false)
        .build()
        .into();

    let mut records = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut query = vec![("day", day.as_str()), ("page_size", "500")];
        if let Some(cursor) = &cursor {
            query.push(("cursor", cursor));
        }
        let mut page = get_page(&agent, &token, &query)?;
        if let Some(Value::Array(rows)) = page.get_mut("data").map(Value::take) {
            records.extend(rows);
        }
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    let bytes = serde_json::to_vec(&records)?;
    Ok(JsonReader::new(std::io::Cursor::new(bytes)).finish()?)
}
```

- `http_status_as_error(false)` lets the code read `Retry-After` and the error body; with
  the default, an error status is an `Err` without them.
- `timeout_global` bounds the whole call; ureq has no timeout by default.

## OAuth client credentials

Fetch a token per run from the client id and secret, both stored as secrets:

```python
token = requests.post(
    'https://auth.example.com/oauth/token',
    data={'grant_type': 'client_credentials', 'scope': 'orders:read'},
    auth=(get_secret_value('orders_client_id'), get_secret_value('orders_client_secret')),
    timeout=(5, 30),
).json()['access_token']
```

A run longer than the token's `expires_in` fetches a new one when a call answers 401.

## Incremental loads

| The API filters by | Keep between runs |
| --- | --- |
| A time window (`since`, `until`) | Nothing: each run reads its day (a run variable or partition) |
| `updated_since` only | The newest `updated_at` loaded, read from the destination table at the start |
| A change feed with a token | The token, in the destination (a one-row table) or the landing folder |

Read the watermark from the destination, not from a file beside the block: then a
restored or rerun destination and its watermark always agree. Overlap the window by a few
minutes and deduplicate on the record id, for rows the API commits late.

## Big answers

```python
with http.get(url, params=params, stream=True, timeout=(5, 300)) as response:
    response.raise_for_status()
    with open(landing / 'export.ndjson', 'wb') as file:
        for chunk in response.iter_content(chunk_size=1 << 20):
            file.write(chunk)
```

Then read the file lazily (`pl.scan_ndjson`, `mageml-polars`), not into memory at once.

## Errors worth knowing

| Status | Meaning | Do |
| --- | --- | --- |
| 400, 422 | The request is wrong | Fail; log the body, which says what |
| 401 | Token missing or expired | Fetch a new token once, then fail |
| 403 | Not allowed | Fail; the account lacks a scope |
| 404 | Wrong URL, or the record is gone | Fail, or skip the record if the API deletes |
| 409 | Conflict (already exists) | Treat as done when the request was a create with a key |
| 429 | Rate limited | Wait `Retry-After`, retry |
| 500, 502, 503, 504 | Server or gateway trouble | Retry with backoff |
