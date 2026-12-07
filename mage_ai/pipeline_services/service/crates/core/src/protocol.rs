//! The HTTP API of a pipeline service, shared by the service and the console.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const API_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            RunStatus::Queued => "queued",
            RunStatus::Running => "running",
            RunStatus::Completed => "completed",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(text: &str) -> Option<RunStatus> {
        Some(match text {
            "queued" => RunStatus::Queued,
            "running" => RunStatus::Running,
            "completed" => RunStatus::Completed,
            "failed" => RunStatus::Failed,
            "cancelled" => RunStatus::Cancelled,
            _ => return None,
        })
    }

    pub fn finished(self) -> bool {
        matches!(
            self,
            RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled
        )
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BlockStatus {
    Pending,
    Running,
    Completed,
    Failed,
    /// An upstream block failed, so this block did not run.
    UpstreamFailed,
    /// A conditional block returned False for it, or for a block upstream of it, so it
    /// did not run; the run still completes, as in Mage.
    ConditionFailed,
    Cancelled,
}

impl BlockStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            BlockStatus::Pending => "pending",
            BlockStatus::Running => "running",
            BlockStatus::Completed => "completed",
            BlockStatus::Failed => "failed",
            BlockStatus::UpstreamFailed => "upstream_failed",
            BlockStatus::ConditionFailed => "condition_failed",
            BlockStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(text: &str) -> Option<BlockStatus> {
        Some(match text {
            "pending" => BlockStatus::Pending,
            "running" => BlockStatus::Running,
            "completed" => BlockStatus::Completed,
            "failed" => BlockStatus::Failed,
            "upstream_failed" => BlockStatus::UpstreamFailed,
            "condition_failed" => BlockStatus::ConditionFailed,
            "cancelled" => BlockStatus::Cancelled,
            _ => return None,
        })
    }
}

/// `POST /v1/pipelines/{pipeline}/runs`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    #[serde(default)]
    pub variables: Map<String, Value>,
    /// The same key returns the run it created before, so a retried request runs once.
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunSummary {
    pub id: String,
    pub pipeline: String,
    pub status: RunStatus,
    /// `api`, `schedule:<trigger>` or `once:<trigger>`.
    pub source: String,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub duration_ms: Option<u64>,
    pub error: Option<String>,
    /// The failed or cancelled run this one retries under the same idempotency key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BlockRunSummary {
    pub block: String,
    pub status: BlockStatus,
    pub attempts: u32,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub duration_ms: Option<u64>,
    pub error: Option<String>,
    #[serde(default)]
    pub outputs: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunDetail {
    #[serde(flatten)]
    pub run: RunSummary,
    pub variables: Map<String, Value>,
    pub blocks: Vec<BlockRunSummary>,
}

/// `GET /v1/snapshot`: everything the console draws, in one bounded response.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct Snapshot {
    pub service_id: String,
    pub revision: String,
    pub sampled_at_unix_ms: u64,
    pub pipelines: Vec<PipelineSnapshot>,
    #[serde(default)]
    pub api_version: u32,
    #[serde(default)]
    pub schedules_enabled: bool,
    #[serde(default)]
    pub started_at_unix_ms: u64,
    #[serde(default)]
    pub models: Vec<ModelSnapshot>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct ModelSnapshot {
    pub name: String,
    pub uri: String,
    pub version: Option<String>,
    pub flavors: Vec<String>,
    /// The model's rollout to a challenger, when its settings have one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout: Option<RolloutSnapshot>,
}

/// Where a model's rollout is: the challenger, the share of keyed rows it answers, the
/// status (`starting`, `canary`, `holding`, `promoted`, `rolled_back`, `paused`), the step
/// (from 1) of how many, and why it last changed.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct RolloutSnapshot {
    pub challenger: String,
    pub share: f64,
    pub status: String,
    pub step: usize,
    pub steps: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct PipelineSnapshot {
    pub id: String,
    /// `idle`, `running` or `paused`.
    pub status: String,
    pub runs_succeeded: u64,
    pub runs_failed: u64,
    pub in_flight: u32,
    pub queued: u32,
    /// Durations of recent finished runs, oldest first.
    pub latency_ms: Vec<u64>,
    /// Finished runs per window, oldest first; `window_seconds` long.
    pub throughput: Vec<u64>,
    pub last_error: Option<String>,
    pub config_revision: u64,
    pub max_in_flight: u32,
    #[serde(default = "default_window")]
    pub window_seconds: u64,
    #[serde(default)]
    pub recent_runs: Vec<RunSummary>,
    #[serde(default)]
    pub triggers: Vec<TriggerSnapshot>,
    #[serde(default)]
    pub blocks: Vec<String>,
    /// A streaming pipeline's live state; batch pipelines have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<StreamSnapshot>,
    /// The monitors of the pipeline's blocks, with their latest results.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub monitors: Vec<MonitorSnapshot>,
}

/// A monitor and its latest checks: `pass`, `hold`, `warn`, `fail` or `error`, or `none`
/// before its first run.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct MonitorSnapshot {
    pub name: String,
    pub block: String,
    pub result: String,
    pub checked_at: Option<String>,
    /// The first check that did not pass, as the run log shows it.
    pub detail: Option<String>,
    /// Results of recent runs, oldest first.
    #[serde(default)]
    pub history: Vec<String>,
}

/// A stream as the service runs it: counters since the service started, lag per partition
/// this instance reads, and what it reads from and writes to.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct StreamSnapshot {
    /// `starting`, `running`, `paused`, `draining`, `failed` or `finished`.
    pub state: String,
    pub batches: u64,
    pub messages_in: u64,
    pub messages_out: u64,
    pub retries: u64,
    /// Times the stream started again by itself after its exactly-once transaction was lost.
    #[serde(default)]
    pub restarts: u64,
    pub dead_lettered_batches: u64,
    pub alerts: u64,
    pub last_error: Option<String>,
    #[serde(default)]
    pub lag: std::collections::BTreeMap<u32, i64>,
    #[serde(default)]
    pub assigned: usize,
    /// "kafka orders", for example.
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub sinks: Vec<String>,
    /// The last minute, one value per second, oldest first.
    #[serde(default)]
    pub rate_in: Vec<u64>,
    #[serde(default)]
    pub rate_out: Vec<u64>,
    #[serde(default)]
    pub lag_history: Vec<i64>,
}

fn default_window() -> u64 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct TriggerSnapshot {
    pub name: String,
    pub kind: String,
    pub schedule: Option<String>,
    pub active: bool,
    pub next_run_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ControlRequest {
    pub pipeline_id: String,
    pub request_id: String,
    pub expected_config_revision: u64,
    pub command: ControlCommand,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlCommand {
    Pause {},
    Resume {},
    SetConcurrency { max_in_flight: u32 },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct ControlReceipt {
    pub request_id: String,
    pub pipeline: PipelineSnapshot,
}
