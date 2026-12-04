# Summarize reviews with an LLM

*A pipeline whose block asks an LLM for a summary of each review, through the project's LLM gateway: a local model first, a hosted one when it is down, emails kept out of the requests, and the run's tokens and cost counted.*

This tutorial summarizes product reviews in a block. The block calls the project's LLM
gateway, which asks a local model and falls back to a hosted one. Reference:
[LLM gateway](llm-gateway.md).

## 1. A local model

Run [Ollama](https://ollama.com) and pull a small model:

```bash
docker run -d --name ollama -p 11434:11434 ollama/ollama
docker exec ollama ollama pull llama3.2:1b
```

## 2. The gateway's settings

Create a project and the service engine, which runs the gateway:

```bash
uv pip install "mage-ml[services]"
mage init llm_demo
```

Save this as `llm_demo/llm.yaml`. The model name `summary` has two routes: the local model,
and OpenAI's when the local one does not answer. Emails in the reviews are replaced with
placeholders before a request leaves; the answer gets them back.

```yaml
routes:
  summary:
    - provider: openai
      base_url: http://localhost:11434/v1
      model: llama3.2:1b
    - provider: openai
      base_url: https://api.openai.com/v1
      api_key_env: OPENAI_API_KEY
      model: gpt-4.1-mini
      price: {input_per_million: 0.40, output_per_million: 1.60}
limits:
  run_usd: 1.0
cache:
  ttl_seconds: 86400
redact: [email]
```

Without `OPENAI_API_KEY` set, the second route says so when it is reached; the local model
answers either way.

## 3. The pipeline

Start MageML with `mage start llm_demo`; it starts the gateway too. Create a pipeline
named `reviews` with a data loader:

```python
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_reviews(*args, **kwargs):
    return pd.DataFrame({
        'review_id': [1, 2, 3],
        'text': [
            'Arrived in two days and works as described. Great value.',
            'The strap broke after a week. Write to me at ana@shop.io for the photos.',
            'Good sound, but the battery lasts four hours, not ten.',
        ],
    })
```

and a transformer after it:

```python
from mage_ai.llm import chat

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer

@transformer
def summarize_reviews(reviews, *args, **kwargs):
    reviews['summary'] = [
        chat([{'role': 'system', 'content': 'Summarize the review in at most eight words.'},
              {'role': 'user', 'content': text}],
             model='summary', context=kwargs, temperature=0)
        for text in reviews['text']
    ]
    return reviews
```

`context=kwargs` counts each call for the block's run, pipeline and block. `temperature=0`
makes the request deterministic, so a second run with the same reviews is answered from the
cache at no cost.

## 4. Run it

```bash
mage run llm_demo reviews
```

The transformer's output has a `summary` column. Stop Ollama (`docker stop ollama`) and
run again with `OPENAI_API_KEY` set: the gateway sends the requests to the second route,
and the block does not change.

## 5. What it cost

From a block or a notebook in the project:

```python
from mage_ai.llm import usage

usage(pipeline='reviews')
```

returns the calls, the cached ones, the tokens and the cost, in all and per route:

```text
{'calls': 3, 'cached': 0, 'prompt_tokens': 162, 'completion_tokens': 27,
 'cost_usd': 0.0001080, 'by_route': {'openai:gpt-4.1-mini': {...}}}
```

The model's calls cost what its `price` says; a local route without `price` costs 0. With
`limits.run_usd: 1.0`, a run that spent a dollar gets `LLMError` 429 on its next call,
which names the limit.
