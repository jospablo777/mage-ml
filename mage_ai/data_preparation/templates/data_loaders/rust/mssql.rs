use mage::mssql::MsSql;
use mage::prelude::*;

// The connection comes from the block's io_config profile (data_provider_profile in its
// settings, default otherwise): MSSQL_HOST, MSSQL_PORT, MSSQL_DATABASE, MSSQL_USER,
// MSSQL_PASSWORD and MSSQL_SCHEMA, as for MageML's Python client. No ODBC driver.
/// Reads a query's rows from SQL Server or Azure SQL into typed columns: integers keep their
/// width, decimal and money stay exact, datetimeoffset is UTC. The query comes from the
/// pipeline variable `query`.
fn load_data(vars: Vars) -> Result<DataFrame> {
    let query: String = vars.get_or("query", "SELECT 1 AS id".to_string())?;
    MsSql::connect()?.query(&query)
}

fn test_has_rows(output: &DataFrame) -> Result<()> {
    ensure!(output.height() > 0, "The query returned no rows");
    Ok(())
}
