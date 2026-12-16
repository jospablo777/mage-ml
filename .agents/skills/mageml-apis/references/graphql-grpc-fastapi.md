# GraphQL, gRPC and FastAPI services

## GraphQL

One `POST` with the query and its variables. Errors come in a 200 answer, under `errors`:
check them, or a failed query looks like an empty result. Checked on MLflow's `/graphql`:

```python
answer = requests.post(f'{ROOT}/graphql', json={
    'query': '''
        query Experiment($id: String!) {
          mlflowGetExperiment(input: {experimentId: $id}) { experiment { name } }
        }
    ''',
    'variables': {'id': '0'},
}, timeout=30)
answer.raise_for_status()
body = answer.json()
if body.get('errors'):
    raise ValueError(f'GraphQL errors: {body["errors"]}')
experiment = body['data']['mlflowGetExperiment']['experiment']
```

- Pass values as `variables`, never by formatting them into the query text.
- Paging is usually Relay cursors: `pageInfo { hasNextPage endCursor }` and
  `after: $cursor`; loop as with a REST cursor, and save the cursor in the checkpoint.
- Ask for only the fields the pipeline uses; servers often limit a query's cost.

## gRPC

Generate the client from the service's `.proto` once, into the project, and commit it:

```bash
# A project folder holds the .proto; the stubs land beside it as utils/grpc/*_pb2*.py.
uv run --with "grpcio-tools==1.80.0" python -m grpc_tools.protoc \
  -I <project> --python_out=<project> --grpc_python_out=<project> \
  <project>/utils/grpc/scores.proto
```

```python
import json

import grpc

from utils.grpc import scores_pb2, scores_pb2_grpc

# Retries UNAVAILABLE with backoff inside the channel; the timeout bounds all attempts.
SERVICE_CONFIG = json.dumps({'methodConfig': [{
    'name': [{'service': 'scores.Scorer'}],
    'retryPolicy': {
        'maxAttempts': 5, 'initialBackoff': '0.1s', 'maxBackoff': '2s',
        'backoffMultiplier': 2, 'retryableStatusCodes': ['UNAVAILABLE'],
    },
}]})


@transformer
def score(customers, **kwargs):
    with grpc.insecure_channel(
        'scorer:50051', options=[('grpc.service_config', SERVICE_CONFIG)],
    ) as channel:
        reply = scores_pb2_grpc.ScorerStub(channel).Score(
            scores_pb2.ScoreRequest(customer_ids=customers['customer_id'].tolist()),
            timeout=30,
        )
    return customers.assign(score=list(reply.scores))
```

- **Match the generator to the runtime.** Generated code requires grpcio at least as new
  as the `grpcio-tools` that wrote it, and protobuf at least as new as the protoc inside
  it. MageML's environment has grpcio 1.84.0 and protobuf 6.33: `grpcio-tools` 1.80.0 fits
  (protobuf 6.31 code); 1.82 and later write protobuf 7 code, which fails to import with
  `VersionError`. Check yours with `uv pip show grpcio protobuf`.
- **Generate with the project as the include path** (`-I <project>`, the `.proto` under
  `utils/grpc/`): the stubs then import each other as `utils.grpc...`. Generated from the
  `.proto` folder itself, they import `scores_pb2` as a top-level module, which fails in
  a block.
- `grpc.secure_channel(target, grpc.ssl_channel_credentials())` for TLS; send tokens as
  metadata: `stub.Score(request, timeout=30, metadata=[('authorization', f'Bearer {token}')])`.
- Retry `UNAVAILABLE` and `RESOURCE_EXHAUSTED`; `DEADLINE_EXCEEDED` only for calls that are
  safe to repeat. Every call gets a `timeout`.
- A server with reflection lists its services (`grpcurl <host:port> list`); Feast's
  registry server has it.

## FastAPI services

Calling one: it describes itself at `/openapi.json` (`/docs` in a browser). Its 422 lists
every refused field:

```json
{"detail": [{"type": "missing", "loc": ["body", "push_source_name"], "msg": "Field required", "input": {}}]}
```

Log `detail` when a call fails; it names the field and the reason.

Serving one from MageML: don't write a FastAPI app around a pipeline. An exported service
(`mage export service`, `mageml-export-service`) answers HTTP calls with typed variables,
retries and run history, built from the pipeline as it is.
