# Every Feast 0.66.0 server endpoint

From the servers themselves for the version the test service pins
(`integration_tests/services/feast`, which runs the feature, registry and offline
servers). `integration_tests/feast/test_feast_endpoints.py` calls each HTTP route, each
registry gRPC method and each offline Flight API on those servers. How to use them:
[feast.md](feast.md).

## Feature server: `feast serve`, port 6566 (13 routes)

| Method | Path | What |
| --- | --- | --- |
| GET | `/chat` | Experimental chat over the feature store (needs an LLM) |
| GET | `/health` | Liveness |
| GET | `/v1/vector_stores` | List vector stores |
| GET | `/v1/vector_stores/{vector_store_id}` | One vector store |
| POST | `/chat` | Experimental chat over the feature store (needs an LLM) |
| POST | `/get-online-features` | Read the latest feature values of entities |
| POST | `/materialize` | Load offline rows of a time range into the online store |
| POST | `/materialize-incremental` | Load offline rows since the last materialization |
| POST | `/push` | Write rows to a push source (online, offline or both) |
| POST | `/retrieve-online-documents` | Vector search over an online store with embeddings |
| POST | `/search` | Text or vector search over feature views |
| POST | `/v1/vector_stores/{vector_store_id}/search` | Search one vector store |
| POST | `/write-to-online-store` | Write rows to a feature view's online store |

Also a WebSocket, `/ws/chat`, and the OpenAPI pages `/docs`, `/redoc`, `/openapi.json`.

## Registry server REST: `feast serve_registry --rest-api`, port 6572 (67 routes)

Under `/api/v1`; most take `?project=<name>`. Its OpenAPI page is `/api/v1/`.

| Method | Path | What |
| --- | --- | --- |
| GET | `/compute_engines` | Get Compute Engine |
| GET | `/compute_engines/all` | List All Compute Engines |
| GET | `/data_sources` | List Data Sources |
| POST | `/data_sources` | Apply Data Source |
| GET | `/data_sources/all` | List Data Sources All |
| DELETE | `/data_sources/{name}` | Delete Data Source |
| GET | `/data_sources/{name}` | Get Data Source |
| GET | `/entities` | List Entities |
| POST | `/entities` | Apply Entity |
| GET | `/entities/all` | List All Entities |
| DELETE | `/entities/{name}` | Delete Entity |
| GET | `/entities/{name}` | Get Entity |
| GET | `/feature_services` | List Feature Services |
| POST | `/feature_services` | Apply Feature Service |
| GET | `/feature_services/all` | List Feature Services All |
| DELETE | `/feature_services/{name}` | Delete Feature Service |
| GET | `/feature_services/{name}` | Get Feature Service |
| GET | `/feature_views` | List All Feature Views |
| POST | `/feature_views` | Apply Feature View |
| GET | `/feature_views/all` | List Feature Views All |
| DELETE | `/feature_views/{name}` | Delete Feature View |
| GET | `/feature_views/{name}` | Get Any Feature View |
| GET | `/features` | List Features |
| GET | `/features/all` | List Features All |
| GET | `/features/{feature_view}/{name}` | Get Feature |
| GET | `/label_views` | List Label Views |
| GET | `/label_views/all` | List Label Views All |
| GET | `/label_views/{name}` | Get Label View |
| GET | `/labels` | List Labels |
| GET | `/labels/all` | List Labels All |
| GET | `/lineage/complete` | Get Complete Registry Data |
| GET | `/lineage/complete/all` | Get Complete Registry Data All |
| GET | `/lineage/objects/{object_type}/{object_name}` | Get Object Relationships Path |
| GET | `/lineage/registry` | Get Registry Lineage |
| GET | `/lineage/registry/all` | Get Registry Lineage All |
| GET | `/materialization_jobs` | List Materialization Jobs |
| GET | `/metrics/popular_tags` | Popular Tags |
| GET | `/metrics/recently_visited` | Recently Visited |
| GET | `/metrics/resource_counts` | Resource Counts |
| POST | `/monitoring/auto_compute` | Auto Compute |
| POST | `/monitoring/auto_compute/log` | Auto Compute Log |
| POST | `/monitoring/compute` | Compute Metrics |
| POST | `/monitoring/compute/log` | Compute Log Metrics |
| POST | `/monitoring/compute/transient` | Compute Transient |
| GET | `/monitoring/jobs/{job_id}` | Get Job Status |
| GET | `/monitoring/metrics/baseline` | Get Baseline |
| GET | `/monitoring/metrics/feature_services` | Get Feature Service Metrics |
| GET | `/monitoring/metrics/feature_views` | Get Feature View Metrics |
| GET | `/monitoring/metrics/features` | Get Feature Metrics |
| GET | `/monitoring/metrics/timeseries` | Get Timeseries |
| GET | `/permissions` | List Permissions |
| POST | `/permissions` | Apply Permission |
| DELETE | `/permissions/{name}` | Delete Permission |
| GET | `/permissions/{name}` | Get Permission |
| GET | `/projects` | List Projects |
| GET | `/projects/{name}` | Get Project |
| POST | `/registry/refresh` | Refresh Registry |
| GET | `/saved_datasets` | List Saved Datasets |
| POST | `/saved_datasets` | Register Saved Dataset |
| GET | `/saved_datasets/all` | List Saved Datasets All |
| POST | `/saved_datasets/create` | Create Dataset |
| GET | `/saved_datasets/data/{name}` | Get Dataset Data |
| GET | `/saved_datasets/jobs` | List Dataset Jobs |
| GET | `/saved_datasets/jobs/{job_id}` | Get Dataset Job Status |
| DELETE | `/saved_datasets/{name}` | Delete Saved Dataset |
| GET | `/saved_datasets/{name}` | Get Saved Dataset |
| GET | `/search` | Search Resources |

## Registry server gRPC: port 6570 (55 methods)

Service `feast.registry.RegistryServer`, with gRPC reflection on. The REST routes above
call the same methods. Feast clients use it with `registry: {registry_type: remote,
path: <host>:6570}`.

`ApplyEntity`, `GetEntity`, `ListEntities`, `DeleteEntity`, `ApplyDataSource`, `GetDataSource`, `ListDataSources`, `DeleteDataSource`, `ApplyFeatureView`, `DeleteFeatureView`, `GetAnyFeatureView`, `ListAllFeatureViews`, `GetFeatureView`, `ListFeatureViews`, `GetStreamFeatureView`, `ListStreamFeatureViews`, `GetOnDemandFeatureView`, `ListOnDemandFeatureViews`, `GetLabelView`, `ListLabelViews`, `ApplyFeatureService`, `GetFeatureService`, `ListFeatureServices`, `DeleteFeatureService`, `ApplySavedDataset`, `GetSavedDataset`, `ListSavedDatasets`, `DeleteSavedDataset`, `CreateDatasetFromRetrieval`, `GetDatasetData`, `GetDatasetJobStatus`, `ListDatasetJobs`, `ApplyValidationReference`, `GetValidationReference`, `ListValidationReferences`, `DeleteValidationReference`, `ApplyPermission`, `GetPermission`, `ListPermissions`, `DeletePermission`, `ApplyProject`, `GetProject`, `ListProjects`, `DeleteProject`, `ApplyMaterialization`, `ListProjectMetadata`, `UpdateInfra`, `GetInfra`, `Commit`, `Refresh`, `Proto`, `GetRegistryLineage`, `GetObjectRelationships`, `ListFeatures`, `GetFeature`

## Offline server: `feast serve_offline`, Arrow Flight, port 8815

Feast clients use it with `offline_store: {type: remote, host: ..., port: 8815}`. Each
call is a Flight command, JSON with an `api` key:

| Flight call | `api` | What |
| --- | --- | --- |
| `do_get` | `get_historical_features` | Point-in-time training rows for an entity frame |
| `do_get` | `pull_all_from_table_or_query` | Every row of a source in a time range |
| `do_get` | `pull_latest_from_table_or_query` | The latest row per entity in a time range |
| `do_get` | `get_table_column_names_and_types_from_data_source` | A source's columns and types |
| `do_put` | `offline_write_batch` | Append rows to a feature view's offline source |
| `do_put` | `write_logged_features` | Store logged feature values |
| `do_put` | `persist` | Save a retrieval as a saved dataset |
| `do_put` | `validate_data_source` | Check that a source can be read |
| `list_flights`, `get_flight_info`, `list_actions` | | Flight's own listing calls |

## Other Feast servers (not run by the tests)

| Command | Protocol | Methods |
| --- | --- | --- |
| `feast listen` | gRPC `GrpcFeatureServer` | `Push`, `WriteToOnlineStore`, `GetOnlineFeatures` |
| `feast serve_transformations` | gRPC `TransformationService` | `GetTransformationServiceInfo`, `TransformFeatures` |
| `feast serve_lineage` | HTTP, OpenLineage | Lineage events of the registry |
| `feast ui` | HTTP | The web UI |
