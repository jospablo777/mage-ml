---
name: mageml-heavy-compute
description: Runs a heavy block with more CPU, memory or a GPU, as a Kubernetes Job, a Ray job or a cloud task. Use when one block needs more than the server has, training needs a GPU, or a block must run apart from the server.
---

# Heavy blocks on more compute

## Use another skill when

| The task | Skill |
| --- | --- |
| Find where the time and memory go first | `mageml-optimize-pipeline` |
| Memory and CPU limits on one machine | `mageml-configure-pipeline` |
| A Spark cluster | `mageml-spark` |
| Other packages, not more compute | `mageml-python-workers` |
| Training that needs a GPU | `mageml-train-model` |
| A service that scales by itself | `mageml-export-service`, `mageml-operate-service` |

## First, make it lighter

A cluster costs setup, start-up time per run and money. Before sending a block away:

| Symptom | Try first |
| --- | --- |
| Out of memory on pandas | Polars lazy scans with the streaming engine, or read only the columns used (`mageml-polars`, `mageml-optimize-pipeline`) |
| CPU-bound row logic | Expressions instead of Python loops; a Rust block (`mageml-rust-blocks`) |
| Other blocks starve it | Block resources and shared limits on one machine (`mageml-configure-pipeline`) |
| It needs other packages | A Python worker (`mageml-python-workers`) |

Send it away when it needs a GPU, more memory than any one server will have, or must not
share the server's machine.

## Pick an executor

| Executor | `executor_type` | Needs | Good for |
| --- | --- | --- | --- |
| Kubernetes Job | `k8s` | MageML running in the cluster, `mage-ml[k8s]`, a service account that creates Jobs | Sized pods, GPUs, the server's image and volumes |
| Ray | `ray` | A Ray cluster's dashboard address; mage-ml on its workers; PostgreSQL or MySQL as MageML's database | Clusters already run for ML; GPU pools |
| AWS ECS, GCP Cloud Run, Azure Container Instances | `ecs`, `gcp_cloud_run`, `azure_container_instance` | The cloud's credentials and a MageML image there | A task per block without a cluster |

The block's own code doesn't change: it runs the same function with the same inputs. Only
its `metadata.yaml` entry does.

## Kubernetes

```yaml
# The project's metadata.yaml: what every k8s block gets, and where GPUs are.
k8s_executor_config:
  resources: {cpu: 250m, memory: 256Mi}
  gpu:
    resource: nvidia.com/gpu
    node_selector: {accelerator: nvidia-l4}
    tolerations:
    - {key: nvidia.com/gpu, operator: Exists, effect: NoSchedule}

# The pipeline's metadata.yaml: the heavy block asks for more.
blocks:
- uuid: train_model
  type: custom
  executor_type: k8s
  executor_config:
    resources: {cpu: "8", memory: 32Gi, gpu: 1}
```

- `resources` sets requests and limits alike, so the pod isn't evicted for using what it
  asked for. The block's settings replace the project's key by key (a block's `pod`
  replaces the whole project `pod`).
- The Job uses the server pod's image and volumes. Outputs must be where both see them:
  `remote_variables_dir: s3://...` or a shared volume; otherwise the block fails before
  its Job starts, saying why.
- `KUBE_NAMESPACE` picks the namespace. The pod's lines stream into the block's log; a
  failed pod (out of memory, image pull) fails the block with the reason; cancelling
  deletes the Job.

## Ray

```yaml
# The project's metadata.yaml
ray_executor_config:
  address: http://ray-head:8265
  resources: {cpu: 8, memory: 32Gi, gpu: 1}
  runtime_env: {pip: [xgboost]}
  env: [AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY]

# The block
- uuid: train_model
  executor_type: ray
  executor_config:
    resources: {cpu: 16, gpu: 2}
```

The project goes to Ray as a zip (without `.git`, `.mage`, environments and caches) and the
job runs `mage run <project> <pipeline> --block-uuid <block>`. Ray workers share no folder
with the server, so a block with blocks after it needs `remote_variables_dir`. A server on
SQLite refuses to send blocks to Ray. Tutorial: `docs-md/guides/pipelines/train-on-ray.md`.

## Done when

| Claim | Evidence |
| --- | --- |
| Lighter options were tried | The table "First, make it lighter" was gone through, and the block still needs more than the machine |
| The block ran on the executor | A triggered run's log shows the pod, job or task; `mage run` and the editor run it locally and prove nothing |
| It got what it asked for | The pod or task shows the requested CPU, memory or GPU, and the block saw the GPU |
| Outputs came back | The next block read the output: both sides see the same storage |
| The cost is known | Start-up and run time are stated, and are worth it against running on the server |

## Gotchas

- **Only triggered runs use the executor.** `mage run` and the editor run the block on
  the machine they run on.
- **Blocks with an executor run alone**, never fused with their neighbours: their
  inputs and outputs are stored, which costs time on large frames
  (`mageml-pipeline-topologies`).
- **Start-up is paid per run**: pulling an image and scheduling a pod or task takes tens
  of seconds to minutes. For many small blocks, make one heavy block instead, or run the
  whole pipeline in one executor (`run_pipeline_in_one_process: true`).
- **Secrets travel with the job**: pass only what the block needs (`env:` for Ray, the
  pod's secrets for Kubernetes), never the whole server environment.
- **GPU code must find the GPU**: check in the block (`torch.cuda.is_available()`) and
  fail with a message instead of training on the CPU for hours.
