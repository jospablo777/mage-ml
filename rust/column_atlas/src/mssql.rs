//! SQL Server for Python blocks: the Rust blocks' client (`mage::mssql` in the block SDK),
//! with frames passed to Python as Arrow IPC (MSSQL.load with `exact_types` or `polars`).
//! The types are the client's: integers in their width, `bit` Boolean, `decimal` and
//! `money` exact, `uniqueidentifier` text, binary types bytes, `datetime2` naive and
//! `datetimeoffset` UTC (see `mage::mssql`). No ODBC driver.

use std::collections::HashMap;

use mage::mssql::MsSql;
use polars::prelude::*;

use crate::error::AtlasError;

fn engine(error: impl std::fmt::Display) -> AtlasError {
    AtlasError::Engine(error.to_string())
}

/// A connection kept for several queries.
pub struct Connection {
    client: MsSql,
}

impl Connection {
    /// Connects with the MSSQL_* settings as JSON (see `MsSql::connect_settings`).
    pub fn open(settings_json: &str) -> Result<Self, AtlasError> {
        let settings: HashMap<String, String> = serde_json::from_str(settings_json)
            .map_err(|e| AtlasError::Invalid(format!("the SQL Server settings: {e}")))?;
        Ok(Connection {
            client: MsSql::connect_settings(&settings).map_err(engine)?,
        })
    }

    /// The result of a query.
    pub fn query(&mut self, sql: &str) -> Result<DataFrame, AtlasError> {
        self.client.query(sql).map_err(engine)
    }

    /// Runs the statements, then writes an Arrow IPC stream's rows into `table` (`schema.table`)
    /// by bulk load, by column name, in one transaction; the rows written.
    pub fn write(
        &mut self,
        ipc: &[u8],
        table: &str,
        statements: &[String],
    ) -> Result<u64, AtlasError> {
        let frame = IpcStreamReader::new(std::io::Cursor::new(ipc))
            .finish()
            .map_err(engine)?;
        self.client
            .write_after(statements, &frame, table)
            .map_err(engine)
    }
}
