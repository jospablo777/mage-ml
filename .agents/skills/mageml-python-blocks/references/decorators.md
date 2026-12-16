# MageML decorators

Imported from `mage_ai.data_preparation.decorators`, each behind an
`if '<name>' not in globals():` guard.

## Blocks of a pipeline

| Decorator | Marks | Block type and folder |
| --- | --- | --- |
| `@data_loader` | The function that loads | data loader, `data_loaders/` |
| `@transformer` | The function that transforms | transformer, `transformers/` |
| `@data_exporter` | The function that writes | data exporter, `data_exporters/` |
| `@custom` | The function that runs | custom, `custom/` |
| `@sensor` | A function called until it returns True | sensor, `sensors/` |
| `@condition` | A function whose False skips the gated blocks | conditional, `conditionals/` |
| `@callback('success' / 'failure' / 'cancelled')` | Functions run after the attached blocks | callback, `callbacks/` |
| `@on_success`, `@on_failure` | Older forms of `@callback('success')` and `('failure')` | callback |
| `@test` | Functions run on the block's output after it runs | any block |

## Other uses

| Decorator | Where |
| --- | --- |
| `@extension` | Extension blocks, such as Great Expectations validation (`mageml-data-quality`) |
| `@data_source`, `@render`, `@columns`, `@configuration`, `@x`, `@y`, `@xy` | Chart and dashboard blocks |
| `@data_integration_source`, `@data_integration_destination`, `@data_integration_catalog`, `@data_integration_config`, `@data_integration_selected_streams`, `@data_integration_query` | Data integration blocks in batch pipelines (`mageml-data-integration`) |
| `@streaming_source`, `@streaming_sink` | Classes that read or write a stream in streaming pipelines (`mageml-stream-pipeline`) |
