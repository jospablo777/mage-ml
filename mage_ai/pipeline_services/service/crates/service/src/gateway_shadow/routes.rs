//! Route parsing: query parameters, route names, and what a route does not support.

use super::{BTreeMap, pipeline_runs_unsupported};

/// The query string as Tornado reads it: each name's first value.
pub(crate) struct Query(pub(crate) BTreeMap<String, String>);

impl Query {
    pub(crate) fn parse(query: &str) -> Query {
        let mut values = BTreeMap::new();
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            values
                .entry(percent_decode(name))
                .or_insert_with(|| percent_decode(value));
        }
        Query(values)
    }

    /// A value Mage reads with `query.get(name, [None])[0]` and then tests for truth. The
    /// operation reads `false` as False (BaseOperation.query).
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .filter(|v| !v.is_empty() && *v != "false")
    }

    /// The names Tornado keeps: it drops those with a blank value.
    fn names(&self) -> impl Iterator<Item = &str> {
        self.0
            .iter()
            .filter(|(_, v)| !v.is_empty())
            .map(|(k, _)| k.as_str())
    }
}

/// The query names each route reads, besides `api_key`. The server refuses any other name a
/// caller who is not an owner sends (`BasePolicy.authorize_query`), and meta names such as
/// _format change the answer, so a query with another name is left to the server.
pub(crate) fn route_names(route: &str) -> &'static [&'static str] {
    match route {
        "block_runs" => &[
            "_limit",
            "_offset",
            "order_by",
            "pipeline_run_id",
            "pipeline_uuid",
        ],
        "logs" => &[
            "_limit",
            "_offset",
            "before_line",
            "block_run_id",
            "block_run_id[]",
            "block_type",
            "block_type[]",
            "block_uuid",
            "block_uuid[]",
            "end_timestamp",
            "level[]",
            "lines",
            "log_path",
            "pipeline_run_id",
            "pipeline_run_id[]",
            "pipeline_schedule_id",
            "pipeline_schedule_id[]",
            "start_timestamp",
            "text",
        ],
        "pipeline_run" => &["_format"],
        "monitor_stats" => &[
            "end_time",
            "group_by_pipeline_type",
            "pipeline_schedule_id",
            "pipeline_uuid",
            "start_time",
        ],
        "pipeline_schedules" => &[
            "_limit",
            "_offset",
            "global_data_product_uuid",
            "order_by",
            "schedule_interval[]",
            "schedule_type[]",
            "search",
            "status[]",
            "tag[]",
        ],
        "pipeline_runs" => &[
            "_limit",
            "_offset",
            "backfill_id",
            "disable_retries_grouping",
            "end_timestamp",
            "include_all_pipeline_schedules",
            "include_pipeline_tags",
            "include_pipeline_type",
            "include_pipeline_uuids",
            "order_by[]",
            "pipeline_uuid",
            "pipeline_uuid[]",
            "start_timestamp",
            "status",
            "status[]",
        ],
        _ => &[],
    }
}

/// The trigger of /`api/pipeline_schedules`/<id>/`pipeline_runs`, the trigger page's runs.
pub(crate) fn schedule_runs(path: &str) -> Option<i64> {
    let id = path
        .trim_end_matches('/')
        .strip_prefix("/api/pipeline_schedules/")?
        .strip_suffix("/pipeline_runs")?;
    (!id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
        .then(|| id.parse().ok())
        .flatten()
}

/// The pipeline of /api/pipelines/<uuid>/<child>.
pub(crate) fn pipeline_child(path: &str, child: &str) -> Option<String> {
    let uuid = path
        .trim_end_matches('/')
        .strip_prefix("/api/pipelines/")?
        .strip_suffix(child)?
        .strip_suffix('/')?;
    (!uuid.is_empty() && !uuid.contains('/')).then(|| percent_decode(uuid))
}

/// Why the gateway leaves a query of a route to the server; None when it answers it.
pub(crate) fn unsupported(
    route: &str,
    query: &str,
    repo_path: Option<&std::path::Path>,
) -> Option<&'static str> {
    let parsed = Query::parse(query);
    let names = route_names(route);
    if parsed
        .names()
        .any(|name| name != "api_key" && !names.contains(&name))
    {
        return Some("a query name the gateway does not read");
    }
    match route {
        "pipeline_runs" => pipeline_runs_unsupported(query, repo_path),
        "monitor_stats" => crate::gateway_monitor::unsupported(&parsed, repo_path),
        "logs" | "pipeline_schedules" if repo_path.is_none() => {
            Some("no repository path (or the project platform)")
        }
        "pipeline_run" => match parsed.get("_format") {
            None => run_detail_unsupported(
                std::env::var("MAGE_TRACE_URL").ok().as_deref(),
                std::env::var_os("MAGE_GATEWAY_LLM_DB")
                    .as_deref()
                    .map(std::path::Path::new),
            ),
            Some("with_basic_details") => None,
            Some(_) => Some("a _format the gateway does not answer"),
        },
        _ => None,
    }
}

/// Why the gateway leaves a run's detail to the server: the server's trace link
/// (`MAGE_TRACE_URL`) and the run's LLM calls (the project's llm.db, `MAGE_GATEWAY_LLM_DB`) are
/// not made here. Without either, both are null in the server's answer too.
pub(crate) fn run_detail_unsupported(
    trace_template: Option<&str>,
    llm_db: Option<&std::path::Path>,
) -> Option<&'static str> {
    if trace_template.is_some_and(|t| t.contains("{trace_id}")) {
        return Some("a trace link (MAGE_TRACE_URL) the gateway does not make");
    }
    if llm_db.is_some_and(std::path::Path::exists) {
        return Some("LLM calls (llm.db) the gateway does not read");
    }
    None
}

pub(crate) fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                match u8::from_str_radix(
                    std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""),
                    16,
                ) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 2;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            byte => out.push(byte),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
