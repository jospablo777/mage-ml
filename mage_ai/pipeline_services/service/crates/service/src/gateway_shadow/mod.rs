//! Shadow reads (ADR-0007): for each route given with --shadow, the gateway still serves
//! the server's answer, then computes its own from the metadata database and compares the
//! two. `/__gateway/shadow`, from loopback only, counts equal, different and failed
//! answers per route and keeps the last differences. A route moves to the gateway only
//! after its shadow reads stay equal.
//!
//! Routes: `block_runs` (GET /api/block_runs, with pipeline_run_id, pipeline_uuid,
//! order_by, _limit and _offset as BlockRunResource reads them) and `pipeline_run`
//! (GET /api/pipeline_runs/<id>, the run page's detail with its block runs).

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{Map, Value, json};

mod block_runs;
mod fields;
mod metadata;
mod pipeline_run;
mod pipeline_runs;
mod pipelines;
mod reading;
mod routes;
mod shadow;

pub(crate) use block_runs::*;
pub(crate) use fields::*;
pub use metadata::*;
pub(crate) use pipeline_run::*;
pub(crate) use pipeline_runs::*;
pub(crate) use pipelines::*;
pub(crate) use reading::*;
pub(crate) use routes::*;
pub use shadow::*;

const RECENT_DIFFERENCES: usize = 20;
/// One served answer in this many is also asked of the server and compared, so serving a
/// route keeps checking it.
pub const SERVED_CHECK_EVERY: u64 = 10;
const ROUTES: &[&str] = &[
    "block_runs",
    "logs",
    "monitor_stats",
    "pipeline_run",
    "pipeline_runs",
    "pipeline_schedules",
];
/// DatabaseResource.DEFAULT_LIMIT.
const DEFAULT_LIMIT: i64 = 40;
#[cfg(test)]
mod basic_details_tests {
    use serde_json::json;

    #[test]
    fn a_run_that_did_not_start_says_why_and_others_have_no_error() {
        let failed = json!({"id": 7, "status": "failed", "execution_date": "d",
            "metrics": {"error": {"error": "x", "message": "The run did not start: disk full"}}});
        assert_eq!(
            super::shadow::run_basic_details(&failed),
            json!({"pipeline_run": {"error": "The run did not start: disk full",
                "execution_date": "d", "id": 7, "status": "failed"}, "metadata": null})
        );
        for metrics in [json!(null), json!({}), json!({"error": "text"})] {
            let run = json!({"id": 8, "status": "completed", "execution_date": "d",
                "metrics": metrics});
            assert_eq!(
                super::shadow::run_basic_details(&run)["pipeline_run"]["error"],
                json!(null)
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_times_read_as_python_writes_them() {
        assert_eq!(
            sqlite_time(Some("2026-10-22 02:15:09.069058".into())),
            "2026-10-22T02:15:09.069058"
        );
        assert_eq!(
            sqlite_time(Some("2026-10-22 02:15:08".into())),
            "2026-10-22T02:15:08"
        );
        assert_eq!(
            sqlite_time(Some("2026-10-22 02:15:08.000000".into())),
            "2026-10-22T02:15:08"
        );
        assert_eq!(sqlite_time(None), Value::Null);
        let at = chrono::DateTime::parse_from_rfc3339("2026-10-22T02:15:09.069058Z")
            .unwrap()
            .to_utc();
        assert_eq!(postgres_time(Some(at)), "2026-10-22T02:15:09.069058+00:00");
    }

    #[test]
    fn to_dict_times_have_a_space() {
        assert_eq!(
            str_time_sqlite("2026-10-22 02:15:09.069058"),
            "2026-10-22 02:15:09.069058"
        );
        assert_eq!(
            str_time_sqlite("2026-10-22 02:15:09.000000"),
            "2026-10-22 02:15:09"
        );
        let at = chrono::DateTime::parse_from_rfc3339("2026-10-22T02:15:09Z")
            .unwrap()
            .to_utc();
        assert_eq!(str_time_utc(at), "2026-10-22 02:15:09+00:00");
        assert_eq!(
            field_value(Kind::Enum, Raw::Text("LOCAL_PYTHON".into())).unwrap(),
            "local_python"
        );
        assert_eq!(field_value(Kind::Bool, Raw::Int(0)).unwrap(), false);
        assert_eq!(
            field_value(Kind::Json, Raw::Text("null".into())).unwrap(),
            Value::Null
        );
    }

    /// The routes against the policies as recorded from the server (contracts/): a viewer
    /// takes each route's action, and every query name a route reads is one the policy
    /// allows a viewer on it. A policy that drops a name fails here, not in production.
    #[test]
    fn routes_conform_to_the_recorded_policies() {
        let matrix: Value = serde_json::from_str(include_str!(
            "../../../../../../../contracts/policy_matrix.json"
        ))
        .unwrap();
        let viewer_may = |entry: &Value| {
            entry
                .as_array()
                .and_then(|e| e.last())
                .and_then(Value::as_array)
                .is_some_and(|roles| roles.iter().any(|r| r == "viewer"))
        };
        let checked = [
            ("block_runs", "block_runs", "list"),
            ("logs", "logs", "list"),
            ("monitor_stats", "monitor_stats", "detail"),
            ("pipeline_run", "pipeline_runs", "detail"),
            ("pipeline_runs", "pipeline_runs", "list"),
            ("pipeline_schedules", "pipeline_schedules", "list"),
        ];
        // A new route is checked too: monitor_stats was left out of this list at first.
        let mut listed: Vec<&str> = checked.iter().map(|(route, _, _)| *route).collect();
        listed.sort_unstable();
        assert_eq!(listed, ROUTES, "every shadow route is checked here");
        for (route, resource, action) in checked {
            assert!(ROUTES.contains(&route), "{route}");
            let action_entry = matrix["actions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a[0] == resource && a[1] == action)
                .unwrap_or_else(|| panic!("no {resource} {action} in the matrix"));
            assert!(
                viewer_may(action_entry),
                "a viewer may not {action} {resource}"
            );
            let allowed: Vec<&str> = matrix["attributes"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|a| {
                    a[0] == resource
                        && a[1] == "query"
                        && a[2] == action
                        && a[3].as_array().is_some_and(|m| m.iter().any(|m| m == 0))
                })
                .flat_map(|a| a[4].as_object().unwrap().iter())
                .filter(|(roles, _)| roles.split(' ').any(|r| r == "viewer"))
                .flat_map(|(_, names)| names.as_array().unwrap().iter())
                .filter_map(Value::as_str)
                .collect();
            for name in route_names(route) {
                // Meta names (`_limit`) are not authorized as queries.
                if !name.starts_with('_') {
                    assert!(
                        allowed.contains(name),
                        "{route} reads {name}, which the policy refuses a viewer"
                    );
                }
            }
        }
    }

    #[test]
    fn queries_with_names_the_server_refuses_or_reads_otherwise_go_to_it() {
        let repo = std::path::Path::new("/repo");
        let ok = |route, query| unsupported(route, query, Some(repo)).is_none();
        assert!(ok("block_runs", "pipeline_uuid=p&_limit=5&api_key=k"));
        // A non-owner's unknown name: the server refuses it.
        assert!(!ok("block_runs", "pipeline_uuid=p&foo=1"));
        // Tornado drops blank values, so the name is not there.
        assert!(ok("block_runs", "pipeline_uuid=p&foo="));
        assert!(!ok("block_runs", "_format=detail"));
        assert!(ok("pipeline_run", ""));
        assert!(ok("pipeline_run", "_format=with_basic_details"));
        assert!(!ok("pipeline_run", "_format=integration_source"));
        assert!(!ok("pipeline_runs", "_format=x"));
        // A run's trace link and LLM calls are the server's.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("llm.db");
        assert!(run_detail_unsupported(None, Some(&db)).is_none());
        assert!(run_detail_unsupported(Some("https://x/no-id"), None).is_none());
        assert!(run_detail_unsupported(Some("https://x/trace/{trace_id}"), None).is_some());
        std::fs::write(&db, b"").unwrap();
        assert!(run_detail_unsupported(None, Some(&db)).is_some());
        // false reads as False.
        assert_eq!(
            Query::parse("include_pipeline_tags=false").get("include_pipeline_tags"),
            None
        );
    }

    #[test]
    fn comparisons_past_the_limit_are_skipped_and_counted() {
        let shadow = Shadow::new(
            Metadata::Sqlite("/x".into()),
            vec!["block_runs".into()],
            None,
        )
        .unwrap();
        let held: Vec<_> = (0..COMPARISONS)
            .map(|_| shadow.comparison_permit("block_runs").unwrap())
            .collect();
        assert!(shadow.comparison_permit("block_runs").is_none());
        assert_eq!(shadow.report()["routes"]["block_runs"]["skipped"], 1);
        drop(held);
        assert!(shadow.comparison_permit("block_runs").is_some());
    }

    #[test]
    fn run_paths_are_digits() {
        let shadow = Shadow::new(
            Metadata::Sqlite("/x".into()),
            vec!["pipeline_run".into()],
            None,
        )
        .unwrap();
        let get = hyper::Method::GET;
        assert_eq!(
            shadow.route_for(&get, "/api/pipeline_runs/12"),
            Some("pipeline_run")
        );
        assert_eq!(
            shadow.route_for(&get, "/api/pipeline_runs/12/block_runs"),
            None
        );
        assert_eq!(shadow.route_for(&get, "/api/pipeline_runs/"), None);
        assert_eq!(shadow.route_for(&get, "/api/block_runs"), None);
        assert_eq!(
            shadow.route_for(&hyper::Method::PUT, "/api/pipeline_runs/12"),
            None
        );
    }

    #[test]
    fn run_lists_answer_the_runs_pages_queries_only() {
        let repo = std::path::Path::new("/project");
        let page = "disable_retries_grouping=true&include_pipeline_tags=true&_limit=30";
        assert_eq!(pipeline_runs_unsupported(page, Some(repo)), None);
        assert_eq!(
            pipeline_runs_unsupported("status=completed", Some(repo)),
            None
        );
        assert!(pipeline_runs_unsupported(page, None).is_some());
        assert!(pipeline_runs_unsupported("pipeline_tag[]=a", Some(repo)).is_some());
        let overview = "include_pipeline_type=1&start_timestamp=1&status=failed";
        assert_eq!(pipeline_runs_unsupported(overview, Some(repo)), None);
        assert!(pipeline_runs_unsupported("status=last_run_failed", Some(repo)).is_some());
        // Retries are grouped now; pipeline_uuid=false groups them unfiltered.
        assert_eq!(
            pipeline_runs_unsupported("pipeline_uuid=p", Some(repo)),
            None
        );
        assert!(pipeline_runs_unsupported("pipeline_uuid=false", Some(repo)).is_some());
        assert_eq!(
            schedule_runs("/api/pipeline_schedules/12/pipeline_runs"),
            Some(12)
        );
        assert_eq!(
            schedule_runs("/api/pipeline_schedules/x/pipeline_runs"),
            None
        );
        assert_eq!(
            pipeline_runs_unsupported("pipeline_uuid=p&disable_retries_grouping=1", Some(repo)),
            None
        );
    }

    #[test]
    fn pipeline_tags_come_from_metadata_yaml() {
        let folder = tempfile::tempdir().unwrap();
        let write = |uuid: &str, text: &str| {
            let dir = folder.path().join("pipelines").join(uuid);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("metadata.yaml"), text).unwrap();
        };
        write("block", "name: a\ntags:\n- nightly\n- finance\n");
        write("inline", "tags: [one, 2]\n");
        write("none", "name: c\ntype: streaming\n");
        assert_eq!(
            pipeline_tags(folder.path(), "block"),
            json!(["nightly", "finance"])
        );
        assert_eq!(pipeline_tags(folder.path(), "inline"), json!(["one", 2]));
        assert_eq!(pipeline_tags(folder.path(), "none"), Value::Null);
        // A deleted pipeline's runs: [] as the server answers, not null (e2e through the
        // gateway, 2026-12-07: 4 of 175 runs lists differed).
        assert_eq!(pipeline_tags(folder.path(), "missing"), json!([]));
        let kind = |uuid: &str| pipeline_config(folder.path(), uuid).map(|c| c.kind);
        assert_eq!(kind("block"), Some(json!("python")));
        assert_eq!(kind("none"), Some(json!("streaming")));
        assert_eq!(kind("missing"), None);
        let mut names: Vec<Value> = pipeline_names(folder.path());
        names.sort_by_key(|v| v.as_str().unwrap_or_default().to_string());
        assert_eq!(names, vec![json!("block"), json!("inline"), json!("none")]);
    }

    #[tokio::test]
    async fn a_connection_that_failed_leaves_the_pool() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("meta.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE t (n INTEGER); INSERT INTO t VALUES (1);")
            .unwrap();
        let metadata = Metadata::Sqlite(path.clone());
        let kept = || {
            SQLITE_POOL
                .lock()
                .unwrap()
                .get(&path)
                .map(Vec::len)
                .unwrap_or(0)
        };
        let rows = read_rows(&metadata, "SELECT n FROM t", &[]).await.unwrap();
        assert!(matches!(rows[0][0], Raw::Int(1)));
        assert_eq!(kept(), 1);
        assert!(
            read_rows(&metadata, "SELECT n FROM missing", &[])
                .await
                .is_err()
        );
        assert_eq!(kept(), 0);
    }

    #[test]
    fn queries_read_each_names_first_value() {
        let query = Query::parse("pipeline_uuid=a%20b&order_by=id+desc&pipeline_uuid=c&_limit=");
        assert_eq!(query.get("pipeline_uuid"), Some("a b"));
        assert_eq!(query.get("order_by"), Some("id desc"));
        assert_eq!(query.get("_limit"), None);
    }

    #[test]
    fn a_difference_names_its_path() {
        let served =
            json!({"block_runs": [{"id": 1, "status": "completed"}], "metadata": {"count": 1}});
        let own = json!({"block_runs": [{"id": 1, "status": "failed"}], "metadata": {"count": 1}});
        assert_eq!(
            first_difference(&served, &own),
            json!({"path": "$.block_runs[0].status", "server": "completed", "gateway": "failed"})
        );
    }

    #[test]
    fn database_urls() {
        assert!(
            matches!(Metadata::parse("sqlite:////tmp/mage-ai.db"), Ok(Metadata::Sqlite(p)) if p == std::path::Path::new("/tmp/mage-ai.db"))
        );
        assert!(
            Metadata::parse("mysql://x")
                .unwrap_err()
                .contains("neither")
        );
        assert_eq!(
            redact_url("postgresql://u:secret@h:5432/db"),
            "postgresql://...@h:5432/db"
        );
    }
}

#[cfg(test)]
mod postgres_tests {
    use super::*;

    /// MageML's three tables in a schema of their own, with statuses as a PostgreSQL enum
    /// as SQLAlchemy makes them.
    const SCHEMA: &str = "
        CREATE TYPE blockrunstatus AS ENUM ('INITIAL', 'RUNNING', 'COMPLETED', 'FAILED');
        CREATE TYPE pipelinerunstatus AS ENUM ('INITIAL', 'RUNNING', 'COMPLETED', 'FAILED');
        CREATE TYPE executortype AS ENUM ('LOCAL_PYTHON', 'K8S');
        CREATE TABLE pipeline_schedule (id serial PRIMARY KEY, name varchar(255),
            pipeline_uuid varchar(255));
        CREATE TABLE pipeline_run (id serial PRIMARY KEY, created_at timestamptz,
            updated_at timestamptz, pipeline_schedule_id integer, pipeline_uuid varchar(255),
            execution_date timestamptz, status pipelinerunstatus, completed_at timestamptz,
            variables json, passed_sla boolean, event_variables json, metrics json,
            backfill_id integer, executor_type executortype, started_at timestamptz);
        CREATE TABLE block_run (id serial PRIMARY KEY, created_at timestamptz,
            updated_at timestamptz, pipeline_run_id integer, block_uuid varchar(255),
            status blockrunstatus, completed_at timestamptz, started_at timestamptz,
            metrics json, attempt integer NOT NULL DEFAULT 0, queued_at timestamptz);
        INSERT INTO pipeline_schedule (name, pipeline_uuid) VALUES ('daily', 'etl');
        INSERT INTO pipeline_run (created_at, updated_at, pipeline_schedule_id, pipeline_uuid,
            execution_date, status, variables, passed_sla, metrics, executor_type)
            VALUES ('2026-10-22 02:15:08+00', '2026-10-22 02:15:09+00', 1, 'etl',
            '2026-10-22 02:15:08.797857+00', 'COMPLETED', '{\"day\": 1}', false, null,
            'LOCAL_PYTHON');
        INSERT INTO block_run (created_at, updated_at, pipeline_run_id, block_uuid, status,
            started_at, completed_at, metrics, attempt) VALUES
            ('2026-10-22 02:15:08+00', '2026-10-22 02:15:09+00', 1, 'load', 'COMPLETED',
             '2026-10-22 02:15:08.934197+00', '2026-10-22 02:15:09.069058+00', '{\"rows\": 3}', 1),
            ('2026-10-22 02:15:08+00', '2026-10-22 02:15:09+00', 1, 'export', 'FAILED',
             null, null, null, 0);
    ";

    #[tokio::test]
    async fn postgres_answers_and_one_connection_for_every_read() {
        let Ok(url) = std::env::var("MAGE_TEST_POSTGRES_URL") else {
            eprintln!("MAGE_TEST_POSTGRES_URL is not set: skipped");
            return;
        };
        let schema = format!("shadow_{}", uuid::Uuid::new_v4().simple());
        let admin = mage_pg::connect_url(&url, "test").await.unwrap();
        admin
            .batch_execute(&format!(
                "CREATE SCHEMA {schema}; SET search_path TO {schema}; {SCHEMA}"
            ))
            .await
            .unwrap();
        let separator = if url.contains('?') { '&' } else { '?' };
        let metadata = Metadata::parse(&format!(
            "{url}{separator}options=-c%20search_path%3D{schema}"
        ))
        .unwrap();

        let listed = block_runs(&metadata, &Query::parse("pipeline_uuid=etl")).await;
        let detail = pipeline_run(&metadata, 1).await;
        let Metadata::Postgres(pg) = &metadata else {
            unreachable!()
        };
        let first = pg.client().await.unwrap();
        let again = block_runs(&metadata, &Query::parse("")).await.unwrap();
        let second = pg.client().await.unwrap();
        admin
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await
            .unwrap();

        let listed = listed.unwrap();
        assert_eq!(listed["metadata"], json!({"count": 2, "next": false}));
        // Newest first by started_at, and PostgreSQL puts a missing one first.
        assert_eq!(listed["block_runs"][0]["block_uuid"], "export");
        assert_eq!(
            listed["block_runs"][1]["completed_at"],
            "2026-10-22T02:15:09.069058+00:00"
        );
        assert_eq!(listed["block_runs"][1]["status"], "completed");
        let run = &detail.unwrap()["pipeline_run"];
        assert_eq!(run["execution_date"], "2026-10-22 02:15:08.797857+00:00");
        assert_eq!(run["executor_type"], "local_python");
        assert_eq!(run["variables"], json!({"day": 1}));
        assert_eq!(run["passed_sla"], false);
        assert_eq!(run["block_runs"][0]["metrics"], json!({"rows": 3}));
        assert_eq!(run["block_runs"][1]["pipeline_schedule_name"], "daily");
        assert_eq!(again["metadata"]["count"], 2);
        assert!(
            std::sync::Arc::ptr_eq(&first, &second),
            "a second connection was opened"
        );
    }
}
