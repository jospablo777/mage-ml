//! `ColumnAtlas`: read-only queries over a Parquet file for the block output explorer of
//! Mage. The engine has no Mage dependency; the Python service resolves and authorizes
//! sources and hands this crate a local file path.

pub mod arrow_stream;
pub mod cleaner;
pub mod column_statistics;
pub mod contract;
pub mod diff;
pub mod engine;
pub mod error;
pub mod excel;
pub mod files;
pub mod format;
pub mod logs;
pub mod mask;
pub mod monitor;
#[cfg(feature = "mssql")]
pub mod mssql;
#[cfg(feature = "mysql")]
pub mod mysql;
pub mod period;
#[cfg(feature = "postgres")]
pub mod postgres;
pub mod schema;
pub mod summary;
pub mod view;
pub mod wkb;

#[cfg(feature = "python")]
mod python;

pub use engine::Table;
pub use error::AtlasError;
pub use view::ViewSpec;
