# Models and features

*Model releases and the Feast feature store.*

Model releases and the Feast feature store.

| Command | What it does |
| --- | --- |
| [`mage feature-store compare`](#mage-feature-store-compare) | What changed in the feature service since the signature was saved; 1 when anything did. |
| [`mage feature-store registry`](#mage-feature-store-registry) | The registry, read with Feast's SDK: its views, services and digest. |
| [`mage feature-store signature`](#mage-feature-store-signature) | What a model trained on the feature service depends on, now. |
| [`mage feature-store skew`](#mage-feature-store-skew) | The service's values online against the offline store now; 1 when they differ. |
| [`mage feature-store training-set`](#mage-feature-store-training-set) | The service's features point in time, by when each row happened and was written. |
| [`mage release-promote`](#mage-release-promote) | Evaluate a version against the model's release policy and, if it passes, move the policy's alias to it. |
| [`mage release-rollback`](#mage-release-rollback) | Give the model's alias back to the version that held it before the last promotion. |
| [`mage release-status`](#mage-release-status) | Show a model's release policy, the version holding its alias and its release log; with --version, evaluate that version against the policy and the current champion. |

## mage feature-store compare

What changed in the feature service since the signature was saved; 1 when anything did.

```text
mage feature-store compare [OPTIONS] SIGNATURE [PROJECT]
```

| Argument or option | What it is |
| --- | --- |
| `SIGNATURE` | a saved signature file. (required) |
| `PROJECT` | the MageML project. |
| `--repo` | the folder with feature_store.yaml (feature_store.repo in metadata.yaml). |
| `--worker` | the Python worker with Feast (feature_store.worker in metadata.yaml). |

## mage feature-store registry

The registry, read with Feast's SDK: its views, services and digest.

```text
mage feature-store registry [OPTIONS] [PROJECT]
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT` | the MageML project. |
| `--repo` | the folder with feature_store.yaml (feature_store.repo in metadata.yaml). |
| `--worker` | the Python worker with Feast (feature_store.worker in metadata.yaml). |
| `--json` |   |

## mage feature-store signature

What a model trained on the feature service depends on, now.

```text
mage feature-store signature [OPTIONS] SERVICE [PROJECT]
```

| Argument or option | What it is |
| --- | --- |
| `SERVICE` | the feature service. (required) |
| `PROJECT` | the MageML project. |
| `--repo` | the folder with feature_store.yaml (feature_store.repo in metadata.yaml). |
| `--worker` | the Python worker with Feast (feature_store.worker in metadata.yaml). |
| `--save` | write it to this file, to keep with a model. |
| `--keep` | keep it in the project's feature_signatures/, where the Feature stores page compares with it. |

## mage feature-store skew

The service's values online against the offline store now; 1 when they differ.

```text
mage feature-store skew [OPTIONS] SERVICE [PROJECT]
```

| Argument or option | What it is |
| --- | --- |
| `SERVICE` | the feature service. (required) |
| `--entity` | key=value,value; repeat for composite keys. (required) |
| `PROJECT` | the MageML project. |
| `--repo` | the folder with feature_store.yaml (feature_store.repo in metadata.yaml). |
| `--worker` | the Python worker with Feast (feature_store.worker in metadata.yaml). |

## mage feature-store training-set

The service's features point in time, by when each row happened and was written.

```text
mage feature-store training-set [OPTIONS] SERVICE [PROJECT]
```

| Argument or option | What it is |
| --- | --- |
| `SERVICE` | the feature service. (required) |
| `--entities` | Parquet with the entity keys and event_timestamp. (required) |
| `--out` | the training set, Parquet. (required) |
| `PROJECT` | the MageML project. |
| `--repo` | the folder with feature_store.yaml (feature_store.repo in metadata.yaml). |
| `--worker` | the Python worker with Feast (feature_store.worker in metadata.yaml). |

## mage release-promote

Evaluate a version against the model's release policy and, if it passes, move the policy's alias to it.

```text
mage release-promote [OPTIONS] PROJECT_PATH MODEL VERSION
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `MODEL` | name of the registered model. (required) |
| `VERSION` | the version to promote. (required) |
| `--force, --no-force` | promote even if the release check does not pass. |

## mage release-rollback

Give the model's alias back to the version that held it before the last promotion.

```text
mage release-rollback [OPTIONS] PROJECT_PATH MODEL
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `MODEL` | name of the registered model. (required) |

## mage release-status

Show a model's release policy, the version holding its alias and its release log; with --version, evaluate that version against the policy and the current champion.

```text
mage release-status [OPTIONS] PROJECT_PATH MODEL
```

| Argument or option | What it is |
| --- | --- |
| `PROJECT_PATH` | path of the MageML project; the current folder when it is left out. (required) |
| `MODEL` | name of the registered model. (required) |
| `--version` | evaluate this version now. |
