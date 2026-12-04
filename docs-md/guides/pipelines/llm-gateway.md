# LLM gateway

*LLM calls from blocks through one gateway per project: routes with fallbacks, redaction, a cache, spending limits, and each call's tokens and cost counted for its run, pipeline and block.*

A project with an `llm.yaml` file gets an LLM gateway: a Rust process (`mage-service llm`)
that MageML starts beside the server. Blocks in Python and Rust call it instead of a
provider, and it:

- tries the routes of a model name in order, and the next one when a route refuses;
- replaces emails, card numbers and your own patterns with placeholders before a request
  leaves, and puts the values back in the answer;
- answers a repeated deterministic request (temperature 0) from its cache;
- refuses calls past a run's or a pipeline's budget, with the limit named;
- records each call's tokens, cost and latency with its run, pipeline and block.

A project without `llm.yaml` has no gateway and MageML calls no LLM service.
Tutorial: [Summarize reviews with an LLM](summarize-reviews-with-an-llm.md).

## llm.yaml

At the project's root:

```yaml
routes:
  summary:                        # the model name blocks ask for
    - provider: openai            # the chat completions API most providers serve
      base_url: http://localhost:11434/v1
      model: llama3.2:1b
    - provider: openai            # tried when the first refuses
      base_url: https://api.openai.com/v1
      api_key_env: OPENAI_API_KEY
      model: gpt-4.1-mini
      price: {input_per_million: 0.40, output_per_million: 1.60}
      requests_per_minute: 500
limits:
  run_usd: 2.0
  pipeline_day_usd: 50
cache:
  ttl_seconds: 86400
redact: [email, credit_card, {name: order, pattern: "ORD-\\d+"}]
```

| Setting | Meaning |
|---|---|
| `routes.<name>` | A model name blocks ask for, and its providers in the order they are tried. |
| `provider` | `openai`: the OpenAI chat completions API, which OpenAI, Azure OpenAI, Ollama, vLLM, Groq, Together, Mistral and most others serve. |
| `base_url` | The API's address up to `/chat/completions`. Default `https://api.openai.com/v1`. |
| `api_key_env` | The environment variable holding the key. It is read at each call, so a rotated key needs no restart. |
| `model` | The provider's model name. |
| `price` | Dollars per million input and output tokens. Without it the route's calls cost 0. Prices are not shipped with MageML: they change often. |
| `requests_per_minute` | The route's rate. Past it, the gateway tries the next route. |
| `timeout_seconds` | How long a call may take. Default 120. |
| `limits.run_usd` | A run's budget. Past it, calls get 429. |
| `limits.pipeline_day_usd` | A pipeline's budget per UTC day. |
| `cache.ttl_seconds` | Keeps answers to deterministic requests (temperature 0, or `cache=True`) this long. |
| `redact` | `email`, `phone`, `credit_card` (Luhn checked), `iban`, or `{name, pattern}` with a regular expression. |

Values can come from the environment with `{{ env_var('NAME') }}`, as in `io_config.yaml`.

### When the next route is tried

| A route answers | The gateway |
|---|---|
| 401, 403 (key refused), 404 (no such model), 408, 409, 429, 5xx, a timeout, no connection, a missing key | tries the next route; after the last, answers 502 (429 when the last was a rate limit) with the last reason |
| 400, 413, 422 | returns it: every route would refuse the same request |

## Calls from Python blocks

```python
from mage_ai.llm import chat, complete, usage

@transformer
def summarize(reviews, *args, **kwargs):
    reviews['summary'] = [
        chat([{'role': 'user', 'content': f'Summarize in five words: {text}'}],
             model='summary', context=kwargs, temperature=0)
        for text in reviews['text']
    ]
    return reviews
```

- `chat(messages, model, context, **params)` returns the answer's text; `complete` returns
  the whole answer in OpenAI's form. `params` go to the provider (`temperature`,
  `max_tokens`, `response_format`...); `cache=True` caches a request that is not
  deterministic.
- `context=kwargs` counts the call for the block's run, pipeline and block, and starts the
  gateway of the block's project if none runs in the process.
- `usage(run=..., pipeline=...)` returns calls, cached calls, tokens and cost, in all and
  per route.
- A refusal raises `LLMError` with the HTTP `status` and the gateway's reason.

Any OpenAI client works too, with `base_url=os.environ['MAGE_LLM_URL'] + '/v1'` and
`api_key=os.environ['MAGE_LLM_TOKEN']`. To count its calls for a run, send the headers
`x-mage-run`, `x-mage-pipeline` and `x-mage-block`.

## Calls from Rust blocks

```rust
use mage::llm::Llm;
use mage::prelude::*;

fn transform(reviews: DataFrame, ctx: BlockContext) -> Result<DataFrame> {
    let llm = Llm::from_env()?.for_block(&ctx);
    let summary = llm.chat("summary", &[("user", "Summarize in five words: ...")])?;
    // ...
}
```

Using `mage::llm` turns on the crate's `llm` feature. `complete(model, request)` takes a
JSON request and returns the whole answer; a refusal is an `LlmError` with its `status`.

## Runs, budgets and records

- A run is its execution partition, so the blocks of one run share one budget in every
  language. Calls made outside a run (the editor) count for their pipeline and block.
- Budgets are checked before each call. Calls already in flight finish, so a run can pass
  its budget by the cost of the calls it made at once.
- Usage and the cache live in `llm.db` in the project's data folder
  (`<variables_dir>/llm/`), with the rendered settings (readable by their owner only).
  Expired cache entries are removed as new ones are written.
- A run's page shows its calls, tokens and cost above its block runs; hovering shows them
  per block. The page reads `llm.db`, so it shows them with no gateway running.
- Requests up to 64 MB are taken. Streamed answers (`stream: true`) are refused for now.

## Metrics

`GET /metrics` on the gateway serves Prometheus counters since it started, per pipeline,
route and status (`ok`, or the provider's error): `mage_llm_calls_total`,
`mage_llm_prompt_tokens_total`, `mage_llm_completion_tokens_total`,
`mage_llm_cost_usd_total`, `mage_llm_call_seconds_total`, and `mage_llm_refused_total` per
pipeline and limit. They hold counts only, and need no token. The gateway listens on a
free loopback port; set `MAGE_LLM_PORT` to fix it for a scraper on the same machine.

## The gateway process

- MageML starts it when the server starts, and a block run outside the server starts its
  own. It listens on a loopback port with a token of its own (`MAGE_LLM_URL`,
  `MAGE_LLM_TOKEN`), and exits with the process that started it.
- It is restarted when it stops. Clients wait for the restart: a refused connection is
  tried again for about eight seconds. A request the gateway took is never sent twice.
- An edit of `llm.yaml` restarts it with the new settings. Settings it rejects leave it
  running with the previous ones, and the server log says why.
- It needs the service engine (`mage-ml[services]`) at a version that has the `llm`
  command.

## Exported services

`mage service build` writes the project's `llm.yaml` into the service as `llm.json`, and
the service serves the gateway to its blocks itself, on a loopback port with a token of its
own; usage and the cache go to `<MAGE_SERVICE_DATA>/llm/llm.db`. Set the keys the routes
name (`api_key_env`) in the service's environment. An `llm.yaml` with templates
(`{{ ... }}`) is refused at export: a service cannot render them.
