# Read logs

`GET /api/pipelines/:pipeline_uuid/logs`

**`pipeline_uuid`** (string, required)

Pipeline UUID of the logs.

Example: `example_pipeline`

**`_limit`** (integer)

Maximum number of logs to be returned in the API response, at most 10,000.

Example: `20`

**`_offset`** (integer)

Skip the first N logs, where N equals `_offset`.

Example: `10`

**`start_timestamp`** (integer)

Read logs on or after a specified timestamp.

Example: `1677648116`

**`text`** (string)

Return only the log lines that contain this text, ignoring case. Up to 200 log files are
searched, each over all its rotated segments, and files without a matching line are left
out. The logs page's search box sets it.

Example: `timeout`

**`log_path`** (string)

Return a window of the lines of one log file, given by the `path` of a log item. Each item
carries the newest 5,000 lines of its log (`MAGE_LOG_WINDOW_LINES`), with `first_line`, the
index of its first line, and `total_lines`, the lines of the log over all its rotated
segments. With `log_path`, `before_line` (default: the end) and `lines` (default 5,000)
return the lines before `before_line`. The path must be a log of this pipeline.

Example: `/home/src/mage_data/default_repo/pipelines/example_pipeline/.logs/54/20230308T045259/load_titanic.log`

**Request**

```curl
curl --request GET \
  --url 'http://localhost:6789/api/pipelines/example_pipeline/logs?_limit=20&_offset=0&start_timestamp=1677648116&api_key=zkWlN0PkIKSN0C11CfUHUj84OT5XOJ6tDZ6bDRO2' \
  --header 'OAUTH-TOKEN: some_really_long_string'
```

**Response**

```json
{
  "logs": [
    {
      "block_run_logs": [
        {
          "name": "solitary_brook.log",
          "path": "/home/src/mage_data/default_repo/pipelines/example_pipeline/.logs/54/20230308T045259/solitary_brook.log",
          "content": "very_long_content"
        },
        {
          "name": "load_titanic.log",
          "path": "/home/src/mage_data/default_repo/pipelines/example_pipeline/.logs/54/20230308T045259/load_titanic.log",
          "content": "the newest lines",
          "first_line": 295002,
          "total_lines": 300002,
          "segments": 5
        }
      ],
      "pipeline_run_logs": [
        {
          "name": "pipeline.log",
          "path": "/home/src/mage_data/default_repo/pipelines/example_pipeline/.logs/55/20230308T045408/pipeline.log",
          "content": "very_long_content \"timestamp\": 1678251278.430712, \"uuid\": \"3de507ebca894100b20ae4a1645724d7\"}\n"
        },
        {
          "name": "pipeline.log",
          "path": "very_long_content"
        }
      ],
      "total_block_run_log_count": 2,
      "total_pipeline_run_log_count": 2
    }
  ],
  "metadata": {}
}
```
