# The pipeline of the landing page

`shop` is the project that [the site](https://jospablo777.github.io/mage-ml/) shows: it loads a
shop's orders in SQL, cleans them in Rust, scores its customers in Python and draws a report in
R. A second pipeline trains the model, and a third one answers over HTTP.

| Pipeline | What it does |
| --- | --- |
| `customer_churn` | The one of the page: orders, clean orders, customers, scores, report. It runs every day at six. |
| `train_churn` | Trains the model that `customer_churn` reads, and refuses one that is worse than the limit. |
| `score_customer` | Scores the customers of a request with the same `churn_score` block. |

## Run it

You need [uv](https://docs.astral.sh/uv/), and for the Rust and R blocks
[Rust](https://jospablo777.github.io/mage-ml/docs/guides/blocks/rust-setup/) and
[R](https://jospablo777.github.io/mage-ml/docs/guides/blocks/r-setup/). In an empty folder, with
`<repository>` as the folder of this repository:

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install "mage-ml[duckdb,services]" scikit-learn skops

mage init shop
mage examples retail shop                      # the orders, always the same ones
cp -R <repository>/website/example/shop/. shop/
mage r init shop                               # the R packages: some minutes the first time

mage run shop train_churn
mage run shop customer_churn
```

`shop/output/churn_report.png` is the report. `mage start shop` opens the project in the browser.

The feature store's worker (`python_workers/feast`) is there to be read: no block of these
pipelines uses it.

## Ask the service

```bash
mage service run churn -p shop --port 6790
```

In another terminal, in the same folder:

```bash
curl -s -X POST "http://127.0.0.1:6790/v1/pipelines/score_customer/runs?wait=60&output=churn_score" \
  -H "Authorization: Bearer $(cat shop/.mage/run/churn/token)" \
  -H "Content-Type: application/json" \
  -d '{"variables": {"rows": [{"customer_id": 7, "recency_days": 212, "frequency": 2, "monetary_usd": 96.4}]}}'
```

## Record it for the page

[website/README.md](../README.md#the-recorded-run) says how.
