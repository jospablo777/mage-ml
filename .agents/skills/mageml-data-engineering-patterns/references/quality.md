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

## Decisions and traps

- **Check before writing and before publishing.** Checks on the input stop a run early and
  cheaply; checks on the result, before readers see it, stop a transformation bug. Write
  to a staging table, check, then publish. Checks that read every row cost more than
  checks on counts and file metadata: order them cheap first.
- **A failed check is a question, not a verdict.** A volume 50% below yesterday is a bug or
  a holiday. Give a person a way to accept it and publish (an approval step,
  `mageml-human-review`), and don't make every check fatal.
- **Rules age.** Today's rules don't cover tomorrow's data: a passing pipeline is not proof
  of good data. Watch the output's distribution over time as well (monitors).
- **Database constraints reject the whole load and stop at the first error.** A producer
  with five problems finds them one failed load at a time. Check in the pipeline first (a
  contract reports every broken rule at once), and keep the constraints as the last line.
- **The producer's rules are not each consumer's.** A column the producer allows to be
  empty may be required by one reader: that reader still checks its input.
- **A compatible change is slower than a rename.** Renaming a column in place breaks every
  reader on the same day. Add the new column, fill both, move readers, then remove the old
  one after an agreed period (`mageml-migrate-database`). A column a consumer still reads
  can't be removed at all without giving them another.
- **Observe in the pipeline what readers will see.** A check that runs beside the load, on
  the data before it was written, misses what the load itself breaks (a date format the
  database refused). A check that runs apart, later, finds problems after consumers used
  the data, and on a day's worth at once.
