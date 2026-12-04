# Train a model on a Ray cluster

*Send one heavy block of a pipeline to a Ray cluster: its lines come back to the block's log, its run to the run history, and the rest of the pipeline stays where it is.*

A block that needs more CPUs, memory or GPUs than the MageML server has can run on a Ray
cluster. This tutorial fits a model in a block that runs as a Ray job. Reference:
[Ray executor](../../production/executors/ray.md).

## 1. A Ray cluster with MageML

The cluster's workers run the block with MageML, so their image has it, with the
`postgres` extra for MageML's database:

```dockerfile
FROM rayproject/ray:2.52.1-py312-cpu
RUN pip install "mage-ml[postgres]"
```

```bash
docker build -t ray-mageml .
docker run -d --name ray -p 8265:8265 --shm-size=1g ray-mageml \
  ray start --head --dashboard-host=0.0.0.0 --block
```

## 2. A database both reach

A Ray job reports its block run to MageML's database, so MageML runs on PostgreSQL that the
cluster reaches too. Start MageML with it:

```bash
export MAGE_DATABASE_CONNECTION_URL=postgresql://mage:secret@db.internal:5432/mage
mage start ray_demo
```

When Ray reaches the database under another address than the server does (a host name inside
the cluster), put that URL in a variable and name it in `database_url_env` below.

## 3. Point the project at the cluster

In the project's `metadata.yaml`:

```yaml
ray_executor_config:
  address: http://localhost:8265
  resources: {cpu: 1}
  database_url_env: RAY_DATABASE_URL
```

## 4. The block

A data loader `fit_price_model` that fits a line to generated sales and reports how well it
fits:

```python
import numpy as np

@data_loader
def fit_price_model(*args, **kwargs):
    rng = np.random.default_rng(7)
    size = rng.uniform(20, 200, 5000)
    price = 1500 * size + 20000 + rng.normal(0, 5000, 5000)
    slope, intercept = np.polyfit(size, price, 1)
    print(f'fitted: price = {slope:.0f} * size + {intercept:.0f}')
    return dict(slope=float(slope), intercept=float(intercept))
```

In the pipeline's `metadata.yaml`, its block runs on Ray:

```yaml
blocks:
- uuid: fit_price_model
  type: data_loader
  executor_type: ray
```

## 5. Run it

Make a trigger for the pipeline and run it once (**Triggers > Run@once**). The block's log
shows the Ray job and the block's own line:

```text
Ray job mage-1-ed200dc54c submitted to http://localhost:8265.
fitted: price = 1500 * size + 19939
```

The block run is completed in the run history like any other. Cancelling the run stops the Ray
job. A block whose output a later block reads needs `remote_variables_dir` in object storage,
as the Ray workers share no folder with the server.
