# Data quality patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 9. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Audit-Write-Audit-Publish | Never expose data that fails checks | Check the input (`@test` on the loader, a data contract), write to a staging table, check it, then publish (swap or upsert into the table readers use); an approval step for a person's sign-off (`approval:` on a block) | Checks cost compute and add latency; they need tuning over time |
| Constraints Enforcer | Stop bad data from entering | Data contracts (`contracts/<name>.yaml`: types, nullability, ranges, patterns, allowed values) with `on_violation: fail`, `drop` or `warn`; `@test` functions; database constraints | All-or-nothing failures can block a whole load; use `drop` with quarantine where partial data is fine |
| Schema Compatibility Enforcer | Stop changes that break consumers | `mage contract-compat` compares a contract with its version at a git revision and says which changes break; run it in CI | Adds a step to every change; agree on what "compatible" means |
| Schema Migrator | Change a schema without breaking consumers | Add new columns beside old ones, backfill, move readers, then drop the old; contracts versioned in git | Rows grow while both exist; some fields can't be removed |
| Offline Observer | Check quality in a separate pipeline | A monitoring pipeline over published outputs; `mage golden compare` against a recorded fingerprint | Findings arrive after the data was used |
| Online Observer | Check quality as part of the pipeline | Monitors on a block's output (`monitors/<name>.yaml`: drift, missing values, row counts, freshness), `fail_block: true` to stop the run | Adds time to every run |

Skills: `mageml-data-quality` (contracts, monitors, golden runs), `mageml-test-pipeline`.
