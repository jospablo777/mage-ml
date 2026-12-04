"""
LLM calls from blocks, through the project's LLM gateway (`mage-service llm`, llm.yaml):
routing and fallbacks, redaction, a cache, spending limits, and each call's tokens and cost
counted for the run, pipeline and block.

    from mage_ai.llm import chat

    @transformer
    def summarize(df, *args, **kwargs):
        return chat([{'role': 'user', 'content': f'Summarize: {df.head()}'}],
                    model='fast', context=kwargs)

The gateway's address and token come from MAGE_LLM_URL and MAGE_LLM_TOKEN, which MageML
sets for block runs; without them the first call starts the project's gateway
(mage_ai.llm_gateway). Any OpenAI client works too, with base_url set to MAGE_LLM_URL +
'/v1'.
"""
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

URL_ENV = 'MAGE_LLM_URL'
TOKEN_ENV = 'MAGE_LLM_TOKEN'


class LLMError(Exception):
    """The gateway refused or a provider failed; `status` is the HTTP status."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


# Waits after a refused connection: the gateway restarts in about a second when it stopped
# or llm.yaml changed. A request the gateway took is never sent twice (it may have cost).
CONNECT_WAITS = (0.2, 0.5, 1.0, 2.0, 4.0)


def _url(context: Optional[Dict[str, Any]] = None) -> str:
    url = os.getenv(URL_ENV)
    if not url:
        from mage_ai.llm_gateway import GatewayNotStarted, ensure_started

        try:
            # A block's kwargs name its project.
            url = ensure_started((context or {}).get('repo_path'))
        except GatewayNotStarted as error:
            raise LLMError(0, str(error)) from None
    if not url:
        raise LLMError(0, f'{URL_ENV} is not set and the project has no llm.yaml: add one '
                          '(see the LLM gateway docs).')
    return url.rstrip('/')


def _refused(error: urllib.error.URLError) -> bool:
    return isinstance(error.reason, ConnectionRefusedError)


def _headers(context: Optional[Dict[str, Any]]) -> Dict[str, str]:
    headers = {'Content-Type': 'application/json'}
    token = os.getenv(TOKEN_ENV)
    if token:
        headers['Authorization'] = f'Bearer {token}'
    context = context or {}
    # A run is its execution partition, as Rust and R blocks name it, so one run's blocks in
    # every language share its budget.
    for name, keys in (('x-mage-run', ('execution_partition', 'pipeline_run_id', 'run_id')),
                       ('x-mage-pipeline', ('pipeline_uuid',)),
                       ('x-mage-block', ('block_uuid',))):
        value = next((context[k] for k in keys if context.get(k) not in (None, '')), None)
        if value is not None:
            headers[name] = str(value)
    return headers


def _request(method: str, path: str, body: Optional[Dict] = None,
             context: Optional[Dict[str, Any]] = None, timeout: float = 600) -> Dict:
    data = json.dumps(body).encode() if body is not None else None
    for attempt in range(len(CONNECT_WAITS) + 1):
        # Read again each time: a gateway restarted on another port updates it.
        request = urllib.request.Request(f'{_url(context)}{path}', method=method,
                                         headers=_headers(context), data=data)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            try:
                message = json.loads(error.read())['error']['message']
            except Exception:  # noqa: BLE001 - not the gateway's error form
                message = str(error)
            raise LLMError(error.code, message) from None
        except urllib.error.URLError as error:
            if not _refused(error) or attempt == len(CONNECT_WAITS):
                raise LLMError(0, f'The LLM gateway at {_url()} did not answer: '
                                  f'{error.reason}') from None
            time.sleep(CONNECT_WAITS[attempt])


def complete(messages: List[Dict[str, Any]], model: str = 'default',
             context: Optional[Dict[str, Any]] = None, **params) -> Dict:
    """The gateway's whole answer, in OpenAI's chat completion form. `params` go to the
    provider (temperature, max_tokens...); cache=True caches a non-deterministic request."""
    return _request('POST', '/v1/chat/completions',
                    dict(params, model=model, messages=messages), context)


def chat(messages: List[Dict[str, Any]], model: str = 'default',
         context: Optional[Dict[str, Any]] = None, **params) -> str:
    """The answer's text."""
    answer = complete(messages, model=model, context=context, **params)
    try:
        return answer['choices'][0]['message']['content']
    except (KeyError, IndexError, TypeError):
        raise LLMError(502, f'The answer has no text: {json.dumps(answer)[:500]}') from None


def usage(run: Optional[str] = None, pipeline: Optional[str] = None) -> Dict:
    """Calls, tokens and cost of a run or a pipeline, in all and per route."""
    query = urllib.parse.urlencode({k: v for k, v in (('run', run), ('pipeline', pipeline))
                                    if v is not None})
    return _request('GET', f'/v1/llm/usage{"?" + query if query else ""}')
