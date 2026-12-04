# Run a heavy block as a Kubernetes Job

*Give one block of a pipeline its own pod with the CPUs, memory or GPUs it needs: its lines come back to the block's log while it runs, and the rest of the pipeline stays on the server.*

When MageML runs in a Kubernetes cluster, a block can run as a Job of its own, sized for what
it does. This tutorial gives a training block 1 CPU and 512 MB, and shows the settings for a
GPU. Reference: [Kubernetes executor](../../production/executors/k8.md).

## 1. What you need

- MageML running in the cluster, with `mage-ml[k8s]` (the Kubernetes client). The Job uses the
  server pod's image and volumes, so the block's code and its outputs are where the server
  has them.
- A service account that may create Jobs and read their pods' logs in the namespace
  (`KUBE_NAMESPACE`, `default` otherwise).

## 2. Size the block

The project's `metadata.yaml` sets what every Kubernetes block gets:

```yaml
k8s_executor_config:
  resources: {cpu: 250m, memory: 128Mi}
```

and the block asks for more in the pipeline's `metadata.yaml`, which wins for it:

```yaml
blocks:
- uuid: train_model
  type: data_loader
  executor_type: k8s
  executor_config:
    resources: {cpu: "1", memory: 512Mi}
```

`resources` sets both the requests and the limits.

## 3. Run it

Run the pipeline from a trigger. The block's log says `Job created.` and then shows the
block's own lines as the Job prints them.

The block run waits for the Job; a Job that fails fails the block, with the pod's reason
(out of memory, an image that does not pull) in its log.

## 4. A GPU

On a cluster with GPU nodes, name them once in the project's settings and ask for GPUs on
the block:

```yaml
k8s_executor_config:
  resources: {cpu: "4", memory: 16Gi, gpu: 1}
  gpu:
    resource: nvidia.com/gpu
    node_selector: {accelerator: nvidia-l4}
    tolerations:
    - {key: nvidia.com/gpu, operator: Exists, effect: NoSchedule}
```

The Job then asks for one `nvidia.com/gpu` and lands on those nodes. The cluster needs its
[GPU device plugin](https://kubernetes.io/docs/tasks/manage-gpus/scheduling-gpus/#using-device-plugins).
