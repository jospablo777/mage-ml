//! The gateway's records in SQLite (`<data>/llm.db`): each call's usage, and the cached
//! answers of deterministic requests.

use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub struct Store {
    db: Mutex<Connection>,
}

#[derive(Debug, Clone, Default)]
pub struct Call {
    pub at_ms: i64,
    pub run: Option<String>,
    pub pipeline: Option<String>,
    pub block: Option<String>,
    pub model: String,
    pub route: String,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cost_usd: f64,
    pub cached: bool,
    pub latency_ms: u64,
    pub status: String,
}

impl Store {
    pub fn open(path: &Path) -> Result<Store, String> {
        let db = Connection::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        db.busy_timeout(std::time::Duration::from_secs(10))
            .and_then(|()| db.pragma_update(None, "journal_mode", "WAL"))
            .and_then(|()| {
                db.execute_batch(
                    "CREATE TABLE IF NOT EXISTS llm_calls (
                        at_ms INTEGER NOT NULL, run TEXT, pipeline TEXT, block TEXT,
                        model TEXT NOT NULL, route TEXT NOT NULL,
                        prompt_tokens INTEGER NOT NULL, completion_tokens INTEGER NOT NULL,
                        cost_usd REAL NOT NULL, cached INTEGER NOT NULL,
                        latency_ms INTEGER NOT NULL, status TEXT NOT NULL);
                     CREATE INDEX IF NOT EXISTS llm_calls_run ON llm_calls(run);
                     CREATE INDEX IF NOT EXISTS llm_calls_pipeline ON llm_calls(pipeline, at_ms);
                     CREATE TABLE IF NOT EXISTS llm_cache (
                        key TEXT PRIMARY KEY, answer TEXT NOT NULL, at_ms INTEGER NOT NULL);
                     CREATE INDEX IF NOT EXISTS llm_cache_at ON llm_cache(at_ms);",
                )
            })
            .map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(Store { db: Mutex::new(db) })
    }

    fn db(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.db
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn record(&self, call: &Call) -> Result<(), String> {
        self.db()
            .execute(
                "INSERT INTO llm_calls VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![
                    call.at_ms,
                    call.run,
                    call.pipeline,
                    call.block,
                    call.model,
                    call.route,
                    call.prompt_tokens.cast_signed(),
                    call.completion_tokens.cast_signed(),
                    call.cost_usd,
                    call.cached,
                    call.latency_ms.cast_signed(),
                    call.status
                ],
            )
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    /// What a run, or a pipeline since a time, spent.
    pub fn spent(&self, column: &str, value: &str, since_ms: i64) -> Result<f64, String> {
        let sql = format!(
            "SELECT COALESCE(SUM(cost_usd), 0) FROM llm_calls WHERE {column} = ?1 AND at_ms >= ?2"
        );
        self.db()
            .query_row(&sql, params![value, since_ms], |row| row.get(0))
            .map_err(|e| e.to_string())
    }

    pub fn cached(&self, key: &str, newer_than_ms: i64) -> Result<Option<String>, String> {
        self.db()
            .query_row(
                "SELECT answer FROM llm_cache WHERE key = ?1 AND at_ms >= ?2",
                params![key, newer_than_ms],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())
    }

    /// Keeps an answer, and drops the answers older than `expired_ms`: the cache holds
    /// one TTL of answers, not every answer ever given.
    pub fn cache(
        &self,
        key: &str,
        answer: &str,
        at_ms: i64,
        expired_ms: i64,
    ) -> Result<(), String> {
        let db = self.db();
        db.execute(
            "DELETE FROM llm_cache WHERE at_ms < ?1",
            params![expired_ms],
        )
        .and_then(|_| {
            db.execute(
                "INSERT OR REPLACE INTO llm_cache VALUES (?1, ?2, ?3)",
                params![key, answer, at_ms],
            )
        })
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    /// How many answers the cache holds.
    pub fn cached_count(&self) -> Result<i64, String> {
        self.db()
            .query_row("SELECT COUNT(*) FROM llm_cache", [], |row| row.get(0))
            .map_err(|e| e.to_string())
    }

    /// Calls, tokens and cost of a run or a pipeline, in all and per route.
    pub fn usage(&self, run: Option<&str>, pipeline: Option<&str>) -> Result<Value, String> {
        let db = self.db();
        let mut statement = db
            .prepare(
                "SELECT route, COUNT(*), SUM(cached), SUM(prompt_tokens), SUM(completion_tokens),
                        SUM(cost_usd)
                 FROM llm_calls
                 WHERE (?1 IS NULL OR run = ?1) AND (?2 IS NULL OR pipeline = ?2)
                   AND status = 'ok'
                 GROUP BY route ORDER BY route",
            )
            .map_err(|e| e.to_string())?;
        let rows = statement
            .query_map(params![run, pipeline], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, f64>(5)?,
                ))
            })
            .map_err(|e| e.to_string())?;
        let (mut calls, mut cached, mut prompt, mut completion, mut cost) = (0, 0, 0, 0, 0.0);
        let mut by_route = serde_json::Map::new();
        for row in rows {
            let (route, n, hits, p, c, usd) = row.map_err(|e| e.to_string())?;
            calls += n;
            cached += hits;
            prompt += p;
            completion += c;
            cost += usd;
            by_route.insert(
                route,
                json!({"calls": n, "cached": hits, "prompt_tokens": p,
                       "completion_tokens": c, "cost_usd": usd}),
            );
        }
        Ok(
            json!({"calls": calls, "cached": cached, "prompt_tokens": prompt,
                  "completion_tokens": completion, "cost_usd": cost, "by_route": by_route}),
        )
    }
}
