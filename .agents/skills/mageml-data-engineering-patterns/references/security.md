# Data security patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 7. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Vertical Partitioner (data removal) | Make deleting a person's data cheap | Keep personal columns in their own table keyed by the person, joined when needed, so a deletion touches one table | Joins cost reads; raw landed data still holds it |
| In-Place Overwriter | Remove or blank a person's rows or attributes where they are | A maintenance pipeline that deletes or nulls by key across the tables that hold them | Rewrites cost I/O; history and backups keep old copies |
| Fine-Grained Accessor for Tables | Limit who sees which rows and columns | Column tags and masking by role (`mageml-sanitize-data`); MageML roles and permissions for pipelines (`mageml-secure-project`); the database's own row and column policies | Policies need attributes to key on; masking in MageML doesn't protect the database itself |
| Fine-Grained Accessor for Resources | Give each job only the cloud access it needs | One credential or role per profile, scoped to its tables and buckets; per-environment profiles | Narrow roles are more work to keep; start narrow anyway |
| Encryptor | Protect data at rest and in transit | TLS to databases (`POSTGRES_SSLMODE: verify-full`, `MYSQL_SSL_MODE: VERIFY_IDENTITY`); the storage's encryption at rest; MageML encrypts its secrets | Losing keys loses data; encryption costs some speed |
| Anonymizer | Remove identifying data | A transformer that drops or generalizes columns before export (`mageml-sanitize-data`) | Information is gone for good |
| Pseudo-Anonymizer | Replace identifiers with stable stand-ins | Hash or map identifiers with a secret salt from MageML secrets in a transformer | Combined columns can still identify a person |
| Secrets Pointer | Use credentials without storing them | `mage_secret_var()`, `env_var()`, `aws_secret_var()` and the other secret-manager functions in `io_config.yaml`; `get_secret_value()` in code | Secrets leak through logs and outputs: never print them |
| Secretless Connector | Connect without any stored secret | Cloud roles and workload identity (IAM roles on AWS, service accounts on GCP) for the machine or pod that runs MageML | Rotation and permissions live in the cloud's console |

## Decisions and traps

- **Plan for deletion when you design storage.** Deleting one person from wide tables,
  history and landed files means rewriting all of them. Keeping personal columns in one
  table keyed by the person makes it one delete, at the price of a join for every reader:
  give readers a view. Backups and old table versions keep the data until they expire.
- **Masked is not anonymous.** A hashed or masked identifier still identifies a person once
  joined with other columns (country, role, dates). Treat pseudonymized data as personal
  data; anonymize (drop or generalize) what must leave its environment, and accept that
  analysis on those columns is gone.
- **Narrow access costs upkeep; wildcards cost safety.** A rule on a name prefix grants
  everything that will ever match it. One identity per workload, scoped to what it reads
  and writes, and reviewed.
- **Row and column rules live in the database.** MageML's masking protects what MageML
  shows; anyone with the database's own credentials sees what the database allows.
  Nested columns can't be granted by field: unnest them into their own columns first.
- **Encryption keys are data you can lose.** A deleted or unreachable key makes the data
  unreadable to you as well. Back up MageML's secrets key (`mageml-backup-and-restore`).
- **A cached secret goes stale.** After a rotation, a long-running process keeps the old
  one until it reloads. Let it fail and restart with idempotent writes, or refresh on a
  timer. Rotate with overlap: issue the new credential, move every consumer, then remove
  the old one.
