-- The shop's nightly export: DuckDB reads the Parquet file directly.
SELECT *
FROM read_parquet('{{ env_var("MAGE_REPO_PATH") }}/data/shop/orders.parquet')
