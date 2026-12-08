//! The command line: commands, their arguments and the settings they share.

use super::{Args, Parser, PathBuf, Subcommand, ValueEnum, jobs};

#[derive(Parser)]
#[command(
    name = "mage-service",
    version,
    about = "Runs pipelines exported from Mage: an HTTP API, schedules, run history and logs.",
    after_help = "Settings also come from MAGE_SERVICE_* environment variables; see `--help` of each command."
)]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Option<Command>,
    #[command(flatten)]
    pub(crate) common: Common,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Serve the HTTP API and run the schedules (the default).
    Serve(ServeArgs),
    /// Run one pipeline once and exit: 0 when it completes, 1 when it fails.
    Run(RunArgs),
    /// Check the manifest and the exported files, then exit.
    Validate,
    /// Show the pipelines, blocks and triggers of this service.
    Info,
    /// List the environment variables the blocks read, and whether each is set.
    Env,
    /// Warm Python workers for the jobs of MageML's scheduler (requests on stdin, events
    /// on stdout); MageML starts it, see docs/development/run-engine.md.
    Jobs(jobs::JobsArgs),
    /// Serve MageML's web server through a Rust gateway: every request and WebSocket passes
    /// to the server at --upstream (ADR-0007); MageML starts it with `MAGE_GATEWAY=on`.
    Gateway {
        /// The address the gateway listens on.
        #[arg(long, default_value = "127.0.0.1:6789")]
        listen: std::net::SocketAddr,
        /// The MageML server's address, host:port.
        #[arg(long)]
        upstream: String,
        /// Exit when the process that started the gateway is gone.
        #[arg(long)]
        exit_with_parent: bool,
        /// MageML's metadata database (<sqlite:///path> or postgresql://...), for --shadow;
        /// MageML passes it in the environment, where ps does not show its password.
        #[arg(long, env = "MAGE_GATEWAY_METADATA_DB", hide_env_values = true)]
        metadata_db: Option<String>,
        /// Routes the gateway also answers from the metadata database and compares with the
        /// server's answers, comma-separated: `block_runs`, `pipeline_run`.
        #[arg(long, value_delimiter = ',')]
        shadow: Vec<String>,
        /// Shadowed routes the gateway answers itself when its decision allows the read; the
        /// server answers the rest.
        #[arg(long, value_delimiter = ',')]
        serve: Vec<String>,
    },
    /// Serve the LLM gateway for blocks: an OpenAI-compatible chat endpoint over the
    /// project's llm.yaml (as JSON), with routing, redaction, a cache, limits and usage per
    /// run (`LLM_GATEWAY.md`).
    Llm {
        /// The settings: the project's llm.yaml as JSON.
        #[arg(long)]
        config: std::path::PathBuf,
        /// Where usage and the cache are kept (llm.db).
        #[arg(long)]
        store: std::path::PathBuf,
        /// The address to listen on; port 0 picks a free one, printed when it listens.
        #[arg(long, default_value = "127.0.0.1:0")]
        listen: std::net::SocketAddr,
        /// Exit when the process that started the gateway is gone.
        #[arg(long)]
        exit_with_parent: bool,
    },
    /// Check that each stream's source and sinks answer, read-only, then exit: 0 when none
    /// failed.
    CheckConnections {
        /// Only this pipeline's stream.
        pipeline: Option<String>,
        /// Print JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Take a savepoint of each stopped stream with a Kafka source: its state files and
    /// the offsets they reflect, to start a new version from with
    /// `MAGE_SERVICE_START_FROM_SAVEPOINT` (SAVEPOINTS.md). Stop the service first.
    Savepoint {
        /// The savepoint's name, such as before-v2.
        name: String,
        /// Only this pipeline's stream.
        #[arg(long)]
        pipeline: Option<String>,
    },
    /// Migrate the run history, or copy a SQLite one into PostgreSQL, then exit.
    Ledger {
        #[command(subcommand)]
        command: LedgerCommand,
    },
    /// Run a Singer source or destination as MageML's Python programs run (ADR-0050), with
    /// their flags: `singer destination postgresql --config_json ... --input_file_path ...`.
    Singer(crate::singer::SingerArgs),
    /// Show the models' rollouts on the service running on this machine, or pause, resume,
    /// promote or roll one back (ROLLOUTS.md).
    Rollout {
        /// status, pause, resume, promote or rollback.
        action: String,
        /// The model; status shows every model's rollout without one.
        model: Option<String>,
        /// `MAGE_SERVICE_PORT`, else the platform's PORT, else 8080.
        #[arg(long, env = "MAGE_SERVICE_PORT")]
        port: Option<u16>,
        /// The service token; else the one a loopback service wrote to its data directory.
        #[arg(long, env = "MAGE_SERVICE_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Print JSON instead of lines.
        #[arg(long)]
        json: bool,
    },
    /// Exit 0 when the local service answers /healthz; for Docker's HEALTHCHECK.
    Health {
        /// `MAGE_SERVICE_PORT`, else the platform's PORT, else 8080.
        #[arg(long, env = "MAGE_SERVICE_PORT")]
        port: Option<u16>,
    },
}

#[derive(Subcommand)]
pub(crate) enum LedgerCommand {
    /// Bring the run history to this engine's schema version.
    Migrate,
    /// Copy a SQLite run history (`runs.db`) into the PostgreSQL one; runs it has are kept.
    Import {
        /// The `runs.db` to copy.
        path: PathBuf,
    },
}

#[derive(Args, Clone)]
pub(crate) struct Common {
    /// The exported service: service.json, the project and the binaries.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_DIR",
        default_value = "/srv/mage-service"
    )]
    pub(crate) dir: PathBuf,
    /// Run history and run outputs.
    #[arg(long, global = true, env = "MAGE_SERVICE_DATA")]
    pub(crate) data: Option<PathBuf>,
    /// The Python that runs Python blocks.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_PYTHON",
        default_value = "python3"
    )]
    pub(crate) python: String,
    /// The Python block worker script.
    #[arg(long, global = true, env = "MAGE_SERVICE_WORKER")]
    pub(crate) worker: Option<PathBuf>,
    /// Python worker processes, which bounds Python blocks running at once.
    #[arg(long, global = true, env = "MAGE_SERVICE_PYTHON_WORKERS")]
    pub(crate) python_workers: Option<usize>,
    /// Blocks a Python worker runs before it is replaced.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_PYTHON_MAX_BLOCKS",
        default_value_t = 200
    )]
    pub(crate) python_max_blocks: u32,
    /// Memory in MB above which a Python worker serving streams is replaced; 0 replaces it
    /// when its memory doubled since its first stream batch plus 256 MB.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_PYTHON_MAX_RSS_MB",
        default_value_t = 0
    )]
    pub(crate) python_max_rss_mb: u64,
    /// Runs of all pipelines at the same time.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_MAX_RUNS",
        default_value_t = 8
    )]
    pub(crate) max_runs: usize,
    /// `env` passed to blocks.
    #[arg(long, global = true, env = "MAGE_SERVICE_ENV", default_value = "prod")]
    pub(crate) environment: String,
    #[arg(long, global = true, env = "MAGE_SERVICE_LOG_FORMAT", value_enum, default_value_t = LogFormat::Text)]
    pub(crate) log_format: LogFormat,
    /// A PostgreSQL run history (`postgres://...`), which instances on several machines
    /// share; without one, `runs.db` in the data directory.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_LEDGER_URL",
        hide_env_values = true
    )]
    pub(crate) ledger_url: Option<String>,
    /// The PostgreSQL schema of this service's run history; one service per schema.
    #[arg(
        long,
        global = true,
        env = "MAGE_SERVICE_LEDGER_SCHEMA",
        default_value = "mage_service"
    )]
    pub(crate) ledger_schema: String,
    /// `off` refuses to start on an older run history instead of migrating it; `mage-service
    /// ledger migrate` then migrates it.
    #[arg(long, global = true, env = "MAGE_SERVICE_LEDGER_MIGRATE", value_enum, default_value_t = Switch::On)]
    pub(crate) ledger_migrate: Switch,
}

impl Common {
    /// The service's folders and the worker as absolute paths. Python workers start in the
    /// project's folder, where a relative `--dir ./orders-service` named nothing: their
    /// script and the blocks' files were not found (I-845).
    pub(crate) fn absolutize(&mut self) {
        self.dir = absolute(&self.dir);
        self.data = self.data.as_ref().map(absolute);
        self.worker = self.worker.as_ref().map(absolute);
    }
}

fn absolute(path: &PathBuf) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.clone())
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum LogFormat {
    Text,
    Json,
}

#[derive(Args)]
pub(crate) struct ServeArgs {
    #[arg(long, env = "MAGE_SERVICE_HOST", default_value = "127.0.0.1")]
    pub(crate) host: String,
    /// `MAGE_SERVICE_PORT`, else the PORT a platform sets (Code Engine, Cloud Run, Render),
    /// else 8080.
    #[arg(long, env = "MAGE_SERVICE_PORT")]
    pub(crate) port: Option<u16>,
    /// Run the active time triggers. Off by default, so a service exported next to a running
    /// Mage does not run the same schedule twice.
    #[arg(long, env = "MAGE_SERVICE_SCHEDULES", value_enum, default_value_t = Switch::Off)]
    pub(crate) schedules: Switch,
    /// The token for every API call. Without one, a service listening on loopback makes one
    /// and writes it to `service-token` in its data directory; any other address needs one.
    #[arg(long, env = "MAGE_SERVICE_TOKEN", hide_env_values = true)]
    pub(crate) token: Option<String>,
    /// A token that can only read runs, logs and the snapshot.
    #[arg(long, env = "MAGE_SERVICE_READ_TOKEN", hide_env_values = true)]
    pub(crate) read_token: Option<String>,
    /// A token that can only send messages to streams with an HTTP source, for webhook
    /// senders; they never hold the service token.
    #[arg(long, env = "MAGE_SERVICE_INGEST_TOKEN", hide_env_values = true)]
    pub(crate) ingest_token: Option<String>,
    /// `off` serves the API without tokens; only for a service no one else can reach.
    #[arg(long, env = "MAGE_SERVICE_AUTH", value_enum, default_value_t = Switch::On)]
    pub(crate) auth: Switch,
    /// Days finished runs and their outputs are kept; 0 keeps them forever.
    #[arg(long, env = "MAGE_SERVICE_RETENTION_DAYS", default_value_t = 30)]
    pub(crate) retention_days: u32,
    /// Seconds running runs get to finish after SIGTERM before they are cancelled.
    #[arg(long, env = "MAGE_SERVICE_SHUTDOWN_SECONDS", default_value_t = 60)]
    pub(crate) shutdown_seconds: u64,
}

/// Serve settings from the environment alone, for `mage-service` without a command.
#[derive(Parser)]
pub(crate) struct DefaultServe {
    #[command(flatten)]
    pub(crate) args: ServeArgs,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub(crate) enum Switch {
    On,
    Off,
}

#[derive(Args)]
pub(crate) struct RunArgs {
    /// The pipeline to run.
    pub(crate) pipeline: String,
    /// A variable for the run's blocks, as key=value; the value is JSON when it parses.
    #[arg(long = "var", value_name = "KEY=VALUE")]
    pub(crate) variables: Vec<String>,
    /// Print the run as JSON instead of a table.
    #[arg(long)]
    pub(crate) json: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_folders_become_absolute() {
        let mut cli = Cli::parse_from([
            "mage-service",
            "--dir",
            "./orders-service",
            "--data",
            "orders-data",
            "--worker",
            "w.py",
        ]);
        cli.common.absolutize();
        let here = std::env::current_dir().unwrap();
        assert!(cli.common.dir.is_absolute());
        assert!(cli.common.dir.starts_with(&here));
        assert!(cli.common.dir.ends_with("orders-service"));
        assert_eq!(cli.common.data, Some(here.join("orders-data")));
        assert_eq!(cli.common.worker, Some(here.join("w.py")));
        // An absolute folder stays as it is.
        let mut cli = Cli::parse_from(["mage-service", "--dir", "/srv/svc"]);
        cli.common.absolutize();
        assert_eq!(cli.common.dir, PathBuf::from("/srv/svc"));
    }
}
