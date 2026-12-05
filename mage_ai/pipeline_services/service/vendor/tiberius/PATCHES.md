# MageML's copy of tiberius 0.13.0

tiberius 0.13.0 from crates.io (MIT or Apache-2.0, LICENSE-MIT.txt and LICENSE-APACHE.txt),
its sources only, connector-mssql's path dependency until a release has the fix below (a
path dependency, since maturin's sdist leaves `[patch.crates-io]` locations out).

## Patch: the scale of time and datetimeoffset in INSERT BULK

`src/tds/codec/token/token_col_metadata.rs`, `Display for MetaDataColumn`: the `INSERT
BULK` column list declared `time` and `datetimeoffset` without their scale (it declares
`datetime2(n)`), so SQL Server read scale 7 and refused the COLMETADATA of a column with
another scale: error 4875, "Invalid column attribute from bcp client for colid N". Every
bulk load into a `datetimeoffset(6)` column failed, which is every table MageML's SQL
Server destination makes. Babelfish for PostgreSQL does not check it. Found on Azure SQL
Edge (SQL Server 15.0) on 2026-12-04; test
`insert_bulk_declares_time_and_datetimeoffset_with_their_scale`.
