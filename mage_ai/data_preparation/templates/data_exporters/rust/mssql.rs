use mage::mssql::{MsSql, WritePolicy};
use mage::prelude::*;

// The connection comes from the block's io_config profile (data_provider_profile in its
// settings, default otherwise): MSSQL_HOST, MSSQL_PORT, MSSQL_DATABASE, MSSQL_USER,
// MSSQL_PASSWORD and MSSQL_SCHEMA. No ODBC driver.
/// Writes the rows to the SQL Server table named by the pipeline variable `table`, by TDS
/// bulk load. The variable `write_policy` is replace (the default), append or fail.
fn export_data(rows: DataFrame, vars: Vars) -> Result<()> {
    let table: String = vars.get_or("table", "mage_output".to_string())?;
    let policy = match vars.get_or("write_policy", "replace".to_string())?.as_str() {
        "append" => WritePolicy::Append,
        "fail" => WritePolicy::Fail,
        _ => WritePolicy::Replace,
    };
    let written = MsSql::connect()?.write(&rows, &table, policy)?;
    println!("Wrote {written} rows to {table}.");
    Ok(())
}
