//! Singer as MageML's Python Singer programs speak it (ADR-0050): the messages, catalogs,
//! state and stream schemas they read and write, and the values and names their
//! destinations produce, so the Rust connectors behind `mage-service singer` are drop-in
//! replacements. No I/O: connector crates do the reading and writing.
//!
//! Python's behavior is the specification: `tests/golden` holds what the Python functions
//! give (scripts/singer/golden.py), and the tests here compare against it.

pub mod destination;
pub mod names;
pub mod pgtext;
pub mod postgres;
pub mod pyvalue;
pub mod records;
pub mod schema;
pub mod source;
pub mod validate;

pub use pyvalue::PyValue;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SingerError {
    #[error("not JSON: {0}")]
    Json(String),
    #[error("{0}")]
    Invalid(String),
}
