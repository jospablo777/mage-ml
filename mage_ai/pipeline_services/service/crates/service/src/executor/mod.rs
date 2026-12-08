//! Runs a pipeline run: its blocks in dependency order, independent branches at the same
//! time, each block with its retries and timeout, as Mage runs them.
//!
//! Outputs pass between blocks as files in the run's directory: tables as Arrow IPC, other
//! values as JSON, `NumPy` or pickle files. When a block fails after its retries, no new block
//! starts; blocks already running finish, the blocks after the failed one are marked
//! `upstream_failed` and the others cancelled, and the run fails with the block's error.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use mage_service_core::io_config;
use mage_service_core::manifest::{Block, Language, Pipeline};
use mage_service_core::protocol::{BlockStatus, RunStatus};
use serde_json::{Map, Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::lineage::{Attempt, Outcome};
use crate::log::RunLog;
use crate::python::{PythonPool, WorkerError};
use crate::service::Service;
use crate::traces::{Kind, Span, SpanContext};

mod block;
mod chain;
mod failure;
mod grouping;
mod integration;
mod results;
mod run;
mod rust_blocks;

pub(crate) use block::*;
pub(crate) use chain::*;
pub(crate) use failure::*;
pub(crate) use grouping::*;
pub(crate) use results::*;
pub(crate) use run::*;
pub(crate) use rust_blocks::*;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_chained_block_names_the_start_up_it_carries() {
        assert_eq!(
            chain_block_message(0.03, 0, Some(503_000)),
            "Completed in 0.03 s in the chain, after 0.47 s starting it."
        );
        assert_eq!(
            chain_block_message(0.03, 0, Some(35_000)),
            "Completed in 0.03 s in the chain."
        );
        assert_eq!(
            chain_block_message(0.01, 2, Some(400_000)),
            "Completed in 0.01 s in the chain."
        );
    }

    fn pipeline(blocks: &Value) -> Pipeline {
        serde_json::from_value(
            json!({"uuid": "p", "name": "p", "max_concurrent_runs": 1, "blocks": blocks}),
        )
        .unwrap()
    }

    fn rust(uuid: &str, upstream: &[&str]) -> Value {
        json!({"uuid": uuid, "type": "transformer", "language": "rust", "file": "x.rs",
               "sha256": "0", "upstream": upstream, "binary": "bin/mage-blocks",
               "entry": format!("block_{uuid}")})
    }

    fn chains_of(pipeline: &Pipeline) -> Vec<Vec<String>> {
        let order: Vec<Block> = pipeline
            .topological_order()
            .unwrap()
            .into_iter()
            .cloned()
            .collect();
        let mut chains: Vec<Vec<String>> = block_chains(&order)
            .into_values()
            .map(|(_, c)| c.into_iter().map(|b| b.uuid).collect())
            .collect();
        chains.sort();
        chains
    }

    #[test]
    fn rust_chains_are_linear_runs_of_bundled_rust_blocks() {
        let python = json!({"uuid": "py", "type": "transformer", "language": "python",
                            "file": "py.py", "sha256": "0", "upstream": ["c"]});
        // a -> b -> c, and c feeds both py and f: the chain is a, b, c and ends at c.
        let fanned = pipeline(&json!([
            rust("a", &[]),
            rust("b", &["a"]),
            rust("c", &["b"]),
            python,
            rust("f", &["c"]),
        ]));
        assert_eq!(chains_of(&fanned), vec![vec!["a", "b", "c"]]);

        // g has two upstream blocks, so it starts no chain with either.
        let joined = pipeline(&json!([
            rust("d", &[]),
            rust("e", &[]),
            rust("g", &["d", "e"]),
            rust("h", &["g"]),
        ]));
        assert_eq!(chains_of(&joined), vec![vec!["g", "h"]]);

        // Different connection profiles cannot share one process.
        let mut x = rust("x", &[]);
        x["io_config"] = json!({"POSTGRES_HOST": "a"});
        let mut y = rust("y", &["x"]);
        y["io_config"] = json!({"POSTGRES_HOST": "b"});
        assert!(chains_of(&pipeline(&json!([x, y]))).is_empty());

        // Python, R and SQL blocks chain in the worker; a Rust block between them splits.
        let worker = |uuid: &str, language: &str, upstream: &[&str]| {
            json!({"uuid": uuid, "type": "transformer", "language": language,
                   "file": "b", "sha256": "0", "upstream": upstream})
        };
        let mixed = pipeline(&json!([
            worker("w1", "python", &[]),
            worker("w2", "r", &["w1"]),
            worker("w3", "sql", &["w2"]),
            rust("r1", &["w3"]),
            worker("w4", "python", &["r1"]),
        ]));
        assert_eq!(chains_of(&mixed), vec![vec!["w1", "w2", "w3"]]);

        // Blocks without the service's one binary run on their own.
        let mut own = rust("o", &[]);
        own.as_object_mut().unwrap().remove("entry");
        assert!(chains_of(&pipeline(&json!([own, rust("p2", &["o"])]))).is_empty());
    }

    #[test]
    fn upstream_outputs_become_arguments_as_in_mage() {
        let one = json!({"kind": "json", "path": "/a"});
        assert_eq!(python_input(std::slice::from_ref(&one)), one);
        assert_eq!(python_input(&[]), json!({"kind": "list", "items": []}));
        assert_eq!(
            rust_input(&[
                json!({"kind": "frame", "format": "ipc", "path": "/f", "origin": "pandas"})
            ])
            .unwrap(),
            json!({"kind": "frame", "format": "ipc", "path": "/f"})
        );
        assert_eq!(rust_input(&[]).unwrap(), json!({"kind": "empty"}));
        assert!(
            rust_input(&[json!({"kind": "pickle", "path": "/p"})])
                .unwrap_err()
                .contains("pickle")
        );
    }
}
