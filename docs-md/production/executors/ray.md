# Ray executor

*Run a heavy block on a Ray cluster: the project goes as the job's working directory, the block's lines come back to its log, and cancelling stops the job.*

A block with `executor_type: ray` runs on a Ray cluster as a Ray job, submitted through the
dashboard's Jobs API. MageML needs no Ray package.

## Set it up

In the project's `metadata.yaml`:

```yaml
ray_executor_config:
  address: http://ray-head:8265        # the dashboard; RAY_ADDRESS otherwise
  resources: {cpu: 8, memory: 32Gi, gpu: 1}
  runtime_env:                         # merged into each job's runtime_env
    pip: [xgboost]
  env: [AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY]   # passed from the server to the job
  headers_env: RAY_DASHBOARD_TOKEN     # optional: sent as Authorization: Bearer <value>
  database_url_env: RAY_DATABASE_URL   # optional: MageML's database as Ray's network reaches it
```

and on the block, in the pipeline's `metadata.yaml`:

```yaml
blocks:
- uuid: train_model
  executor_type: ray
  executor_config:
    resources: {cpu: 16, gpu: 2}       # overrides the project's
```

The Block settings' executor list has **ray** too.

## What runs where

- The project goes to Ray as a zip of its folder (without `.git`, `.mage`, virtual
  environments, caches and `mage_data`), uploaded once per content: the same files are not
  sent again.
- The job runs `mage run <project> <pipeline> --block-uuid <block>` there, with
  `resources` as the job's CPUs, GPUs and memory. It reports the block run to MageML's
  database, as a Kubernetes Job does.
- What the block prints comes back into its log in MageML while it runs. A failed job's
  message is the block's error.
- Cancelling the block run, or its timeout, stops the Ray job.

## What the cluster needs

- **mage-ml** on its workers: in the cluster's image, or `runtime_env.pip`.
- **A database it can reach**: MageML's database is PostgreSQL or MySQL
  (`MAGE_DATABASE_CONNECTION_URL`, passed to the job). A server on SQLite refuses to send a
  block to Ray, since no worker could report to it. When Ray reaches the same database
  under another address (a host name inside the cluster), name the variable that holds it
  in `database_url_env`.
- **The `postgres` extra** for a PostgreSQL database: `mage-ml[postgres]` on the workers.
- **Object storage for outputs**: Ray workers share no folder with the server, so a block
  with blocks after it needs `remote_variables_dir: s3://...` (or `gs://...`); without it
  the block fails before anything is sent, saying so.

For a Kubernetes cluster without Ray, see the [Kubernetes executor](k8.md)
and its `resources` with GPUs.

Tutorial: [Train a model on a Ray cluster](../../guides/pipelines/train-on-ray.md).
