//! mage-service: runs pipelines exported from a Mage project, without Mage.
#![cfg_attr(
    test,
    allow(
        clippy::float_cmp,
        reason = "tests compare exact, deterministic results"
    )
)]

use mage_ledger as ledger;
use mage_log as log;

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod alerts;
mod api;
mod audit;
mod audit_pg;
mod audit_ship;
mod aws;
mod azure;
mod broadcast;
mod contract;
mod environment;
mod executor;
mod gateway;
mod gateway_auth;
mod gateway_logs;
mod gateway_monitor;
mod gateway_policy;
mod gateway_scheduler;
mod gateway_schedules;
mod gateway_shadow;
mod gcp;
mod http_serve;
mod ibm;
mod jobs;
mod keyed_state;
mod lineage;
mod llm;
mod monitor;
mod python;
mod resident;
mod rollout;
mod run_logs;
mod savepoints;
mod scheduler;
mod secrets;
mod service;
mod shadow;
mod singer;
mod state_files;
mod stream;
mod stream_chain;
mod stream_lookup;
mod stream_pattern;
mod stream_python;
mod stream_python_sink;
mod stream_python_source;
mod stream_rust;
mod stream_source;
#[cfg(feature = "sql")]
mod stream_sql;
mod stream_time;
mod stream_trace;
mod stream_window;
mod streams;
mod supervise;
mod traces;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use mage_service_core::manifest::{Language, MANIFEST_FILE, Manifest, TriggerKind};
use mage_service_core::protocol::{BlockStatus, RunStatus};
use serde_json::{Map, Value};

use crate::ledger::Ledger;
use crate::python::{PythonConfig, PythonPool};
use crate::service::{Config, Service};

mod cli;
mod commands;
mod run_once;
mod serving;

use cli::{
    Cli, Command, Common, DefaultServe, LedgerCommand, LogFormat, RunArgs, ServeArgs, Switch,
};
use commands::{
    check_connections, data_dir, env_report, info, ledger_command, ledger_location, load_manifest,
    load_secrets, savepoint_command, validate,
};
use run_once::{listen_port, run_once};
use serving::{
    WarmPython, health, rollout_command, serve, shutdown_signal, start_service, terminate_signal,
};

fn main() -> ExitCode {
    // One TLS provider for every client that takes the process default (MySQL's, among
    // others); with ring and aws-lc-rs both linked, rustls cannot pick and panics.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut cli = Cli::parse();
    cli.common.absolutize();
    log::init(match cli.common.log_format {
        LogFormat::Text => log::Format::Text,
        LogFormat::Json => log::Format::Json,
    });
    supervise::log_panics();
    let command = cli
        .command
        .unwrap_or_else(|| Command::Serve(DefaultServe::parse_from(["mage-service"]).args));
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("Could not start the runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(async move {
        match command {
            Command::Serve(args) => serve(cli.common, args).await,
            Command::Run(args) => run_once(cli.common, args).await,
            Command::Validate => validate(&cli.common).map(|()| ExitCode::SUCCESS),
            Command::Info => info(&cli.common).map(|()| ExitCode::SUCCESS),
            Command::Health { port } => Ok(health(listen_port(port))),
            Command::Rollout {
                action,
                model,
                port,
                token,
                json,
            } => Ok(rollout_command(
                &cli.common,
                &action,
                model.as_deref(),
                listen_port(port),
                token,
                json,
            )),
            Command::Singer(args) => {
                log::to_stderr();
                let handle = tokio::runtime::Handle::current();
                tokio::task::spawn_blocking(move || singer::run(&args, handle))
                    .await
                    .map_err(|e| format!("the Singer program stopped: {e}"))
            }
            Command::Env => env_report(&cli.common),
            Command::Ledger { command } => ledger_command(&cli.common, command),
            Command::Savepoint { name, pipeline } => {
                savepoint_command(&cli.common, &name, pipeline.as_deref())
            }
            Command::CheckConnections { pipeline, json } => {
                // Its report is alone on stdout; the connectors' lines go to stderr.
                log::to_stderr();
                Box::pin(check_connections(&cli.common, pipeline.as_deref(), json)).await
            }
            Command::Jobs(args) => {
                log::to_stderr();
                jobs::run(args).await
            }
            Command::Llm {
                config,
                store,
                listen,
                exit_with_parent,
            } => {
                if exit_with_parent {
                    gateway::exit_with_parent();
                }
                llm::serve(&config, &store, listen)
                    .await
                    .map(|()| ExitCode::SUCCESS)
            }
            Command::Gateway {
                listen,
                upstream,
                exit_with_parent,
                metadata_db,
                shadow,
                serve,
            } => {
                if exit_with_parent {
                    gateway::exit_with_parent();
                }
                traces::init("mageml-gateway", traces::Protocol::Grpc);
                let shadow = match (shadow.is_empty(), metadata_db) {
                    (true, _) => None,
                    (false, Some(url)) => {
                        Some(gateway_shadow::Metadata::parse(&url).and_then(|db| {
                            gateway_shadow::Shadow::serving(
                                db,
                                shadow,
                                gateway_auth::AuthSettings::from_env(),
                                serve,
                            )
                        })?)
                    }
                    (false, None) => return Err("--shadow needs --metadata-db.".to_string()),
                };
                gateway::run(listen, upstream, shadow)
                    .await
                    .map(|()| ExitCode::SUCCESS)
            }
        }
    });
    match result {
        Ok(code) => code,
        Err(message) => {
            log::error(&message);
            ExitCode::FAILURE
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_once::port_from;
    use crate::serving::{Stop, TOKEN_FILE, generated_token, is_loopback};
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn the_port_is_the_configured_one_else_the_platforms_else_8080() {
        assert_eq!(port_from(Some(9000), Some("7000")), 9000);
        assert_eq!(port_from(None, Some("7000")), 7000);
        assert_eq!(port_from(None, Some("not a port")), 8080);
        assert_eq!(port_from(None, None), 8080);
    }

    /// I-618: SIGTERM is caught from the moment `terminate_signal` returns, before anything
    /// polls the stream; a handler made on the first poll left a window that ended the
    /// service with -15. Were it missing, this would end the test process.
    #[tokio::test]
    async fn sigterm_is_caught_as_soon_as_the_handler_is_made() {
        let terminate = terminate_signal();
        assert!(terminate.is_some());
        // SAFETY: raise has no preconditions.
        unsafe {
            libc::raise(libc::SIGTERM);
        }
        let stop = tokio::time::timeout(Duration::from_secs(5), shutdown_signal(terminate))
            .await
            .expect("the signal was received");
        assert_eq!(stop, Stop::Terminate);
    }

    #[tokio::test]
    async fn without_a_sigterm_handler_the_wait_does_not_end_by_itself() {
        // A closed SIGTERM stream ended the service at once, saying only "Stopping".
        let waited = tokio::time::timeout(Duration::from_millis(300), shutdown_signal(None)).await;
        assert!(
            waited.is_err(),
            "the service stopped with no stop asked for: {waited:?}"
        );
    }

    #[test]
    fn loopback_addresses() {
        for host in ["127.0.0.1", "::1", "[::1]", "localhost", "127.0.0.2"] {
            assert!(is_loopback(host), "{host}");
        }
        for host in ["0.0.0.0", "::", "10.0.0.5", "example.com"] {
            assert!(!is_loopback(host), "{host}");
        }
    }

    #[test]
    fn a_reachable_service_needs_a_token() {
        let folder = tempfile::tempdir().unwrap();

        let error = generated_token("0.0.0.0", folder.path()).unwrap_err();

        assert!(error.contains("Set MAGE_SERVICE_TOKEN"), "{error}");
        assert!(!folder.path().join(TOKEN_FILE).exists());
    }

    #[test]
    fn a_loopback_service_keeps_its_token_in_a_private_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join(TOKEN_FILE);
        std::fs::write(&path, "old").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

        let token = generated_token("127.0.0.1", folder.path()).unwrap();

        assert_eq!(token.len(), 64);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), token);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}
