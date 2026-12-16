//! The manifest and HTTP protocol of Mage pipeline services: pipelines exported from a
//! Mage project that run as standalone Docker services.
#![cfg_attr(
    test,
    allow(
        clippy::float_cmp,
        reason = "tests compare exact, deterministic results"
    )
)]

pub mod io_config;
pub mod json;
pub mod manifest;
pub mod plan;
pub mod protocol;
pub mod redact;
pub mod run_rules;
pub mod run_variables;
pub mod time;
pub mod workers;
