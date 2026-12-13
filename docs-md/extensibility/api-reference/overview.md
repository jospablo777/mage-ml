# API overview

*The UI calls the same API you can call. This section shows how to authenticate, make calls, and add endpoints.*

To call the API, follow the [quickstart](#quickstart) below. To add or change endpoints,
read the [components](#components) section.

An API endpoint is made of three components, each with its own page:
[Resources](resources.md),
[Policies](policies.md) and
[Presenters](presenters.md).

## Quickstart

<details><summary>Obtain API key</summary>

The API key is the client ID of MageML's built-in OAuth application:
`zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2` (`OAUTH2_APPLICATION_CLIENT_ID` in
`mage_ai/settings/server.py`). It is the same for every MageML server, so it is not a
secret; the OAuth token identifies the user.

</details>

<details><summary>Initialize session</summary>

Sign in with a user's email (or username) and password. The server creates a default
owner, `admin@admin.com` with password `admin`, unless `DEFAULT_OWNER_EMAIL`,
`DEFAULT_OWNER_USERNAME` and `DEFAULT_OWNER_PASSWORD` set others.

```python
import requests

base_url = 'http://localhost:6789'

s = requests.Session()
s.headers['X-API-KEY'] = 'zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2'

r = s.post(
    base_url + '/api/sessions',
    json={'session': {'email': 'admin@admin.com', 'password': 'admin'}},
)
mage_session = r.json()['session']
```

</details>

<details><summary>Authenticate session</summary>

Send the session's `token` in the `oauth_token` cookie:

```python
token = mage_session.get('token')
s.headers['Cookie'] = f'oauth_token={token}'
```

</details>

<details><summary>Make API calls</summary>

List all pipelines:

```python
pipelines_url = base_url + '/api/pipelines'
r = s.get(pipelines_url)
list_pipelines = r.json()

print(list_pipelines)
```

</details>

## Authentication

User authentication is on by default (`REQUIRE_USER_AUTHENTICATION` defaults to `true`).
While it is on, a request must include:

1. The API key
1. An OAuth token

With `REQUIRE_USER_AUTHENTICATION=false`, the API accepts requests without either.

### API key

Send the API key in the `X-API-KEY` header, as the `api_key` query parameter, or as
`api_key` in the JSON body of a `POST` request.

### OAuth token

Create a [session](sessions/overview.md) to get a token. The
`token` in the session payload is **encoded**. The answer to the sign-in also sets it as the
`oauth_token` cookie, HttpOnly and `SameSite=Strict`, so a browser or a client that keeps
cookies (such as a `requests.Session`) sends it without more code. There are three ways to
send it:

1. The encoded token in the cookie header:

```json
{"Cookie": "oauth_token=[TOKEN-FROM-RESPONSE]"}
```

2. The decoded token in the `OAUTH-TOKEN` header:

```json
{"OAUTH-TOKEN": "[DECODED-TOKEN-FROM-RESPONSE]"}
```

3. The decoded token as a bearer token:

```json
{"Authorization": "Bearer [DECODED-TOKEN-FROM-RESPONSE]"}
```

To decode a token:
```python
from mage_ai.authentication.oauth2 import decode_token

decoded_token = decode_token(token_from_session_response)['token']
```

### Examples

Decoded token, API key in the URL:

```curl
curl -X GET "localhost:6789/api/pipelines?api_key=zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2" \
    -H "OAUTH-TOKEN: [DECODED-TOKEN-FROM-RESPONSE]"
```

Decoded token, API key in the body:

```curl
curl -X POST "localhost:6789/api/pipelines" \
    -H "OAUTH-TOKEN: [DECODED-TOKEN-FROM-RESPONSE]" \
    -d '{
        "api_key": "zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2",
        "pipeline": {}
    }'
```

Encoded token, API key in the header:

```curl
curl -X POST "localhost:6789/api/pipelines" \
    -H "X-API-KEY: zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2" \
    -H "Cookie: oauth_token=[TOKEN-FROM-RESPONSE]" \
    -d '{
        "pipeline": {}
    }'
```

### Responses

Errors are returned in the `error` key of the payload. The payload's `status` is `200`
and so is the HTTP status, except for an invalid API key or OAuth token, which return
HTTP `401`. Add `_http_error_codes=true` to the query to get the error's code as the HTTP
status and the payload's `status`. The following is a response from a failed sign-in:

```json
{
    "error": {
        "code": 404,
        "message": "Email/username and/or password invalid.",
        "type": "record_not_found"
    },
    "status": 200
}
```

To check for an error:
```python
err_code = (r.json().get('error') or {}).get('code')
```

Error codes:

| Code | When | `type` |
| --- | --- | --- |
| `400` | The body is not JSON, the resource member (`pipeline`, `block`) is not an object, a required field is missing or blank, a field has the wrong shape, a nested resource is created without its parent route | `record_invalid`, `parent_required` |
| `403` | The user may not do this | `unauthorized_access` |
| `404` | The record, file or pipeline is not there | `record_not_found` |
| `405` | The resource has no such action (for example, client pages cannot be created) | `method_not_allowed` |
| `409` | A pipeline or block of that name already exists, or the code changed since it was opened | `already_exists`, `content_conflict` |
| `500` | A fault in the server; the trace is in the server log | |

A `400` names the field: `{"block": {"configuration": "x"}}` answers
`configuration is an object, not text.`

### Pages

A list answers one page: `_limit` records (each resource has its own default, such as 40),
from `_offset` on. Its `metadata` has `count`, the number of records the list matches, and
`next`, true when there are more after this page.

A page holds at most 10,000 records. A larger `_limit` gets 10,000, with `next` true when
there are more; read the rest with `_offset`. A negative `_limit` reads as 0.

```python
runs, offset = [], 0
while True:
    page = requests.get(f'{url}/api/pipeline_runs', headers=headers,
                        params={'_limit': 10000, '_offset': offset}).json()
    runs += page['pipeline_runs']
    if not page['metadata']['next']:
        break
    offset += 10000
```

### Declaring what a resource takes

A resource declares what a create or update needs; the API checks it before the resource
runs and answers `400`:

```python
class BlockResource(GenericResource):
    create_requires = (('name', 'uuid', 'block_action_object'),)  # one of each group
    payload_nonempty = ('name',)  # not null or blank when sent
    payload_types = dict(configuration=dict, upstream_blocks=List[str])

class PipelineScheduleResource(DatabaseResource):
    create_parents = ('pipelines',)  # POST /api/pipelines/<uuid>/pipeline_schedules
```

## Components

To call the API, use the [quickstart](#quickstart) above. An endpoint is built from three components:

1. [Resources](resources.md)
2. [Policies](policies.md)
3. [Presenters](presenters.md)

If you'd like to contribute a new endpoint, you'll need to create one of each. To update an endpoint, it's important to understand how they work together.

**Resources** are the core of the API. They define the endpoints and the logic behind them. They are the only component that is required to create a new endpoint. They are also the only component that is required to update an existing endpoint.

**Policies** determine what actions can be taken on a resource: what attributes can be read, and which attributes can be written.

**Presenters** determine what attributes of the resource are returned to the client in the response. You can have different sets of attributes be included in the response based on the action (e.g. create, detail, delete, list, update) or a custom format.

For examples of each, see the [`mage_ai/api`](https://github.com/jospablo777/mage-ml/tree/main/mage_ai/api) directory.

## Testing

Create a test file in `mage_ai/tests/api/operations/test_[resource_name].py`;
replace `resource_name` with the name of your resource.

Paste in the following sample code into your file:

```python
from mage_ai.orchestration.db.models.oauth import User
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user

class SomeResourceOperationTests(BaseApiTestCase):
    model_class = User

    async def test_execute_delete(self):
        user = create_user(email=self.faker.email())

        await self.base_test_execute_delete(user.id)

    async def test_execute_detail(self):
        user = create_user()
        await self.base_test_execute_detail(user.id, dict(
            email=user.email,
            username=user.username,
        ))
```

This is only a sample test file. It’s running tests on the `UserResource`.
You’ll need to update the test logic to unit test your custom API endpoint.
