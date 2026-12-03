//! SQL Server for Python blocks: the Rust blocks' client (`mage::mssql` in the block SDK),
//! with frames passed to Python as Arrow IPC (MSSQL.load with `exact_types` or `polars`).
//! The types are the client's: integers in their width, `bit` Boolean, `decimal` and
//! `money` exact, `uniqueidentifier` text, binary types bytes, `datetime2` naive and
//! `datetimeoffset` UTC (see mage::mssql). No ODBC driver.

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

    /// The result of a query as an Arrow IPC stream.
    pub fn query(&mut self, sql: &str) -> Result<Vec<u8>, AtlasError> {
        let mut frame = self.client.query(sql).map_err(engine)?;
        let mut buffer = Vec::new();
        IpcStreamWriter::new(&mut buffer)
            .finish(&mut frame)
            .map_err(engine)?;
        Ok(buffer)
    }
}
