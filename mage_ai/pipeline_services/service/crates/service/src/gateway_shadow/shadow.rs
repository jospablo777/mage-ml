//! Shadow reads: the served answer compared with the gateway own, counted per route.

use super::{
    BTreeMap, Metadata, Mutex, PathBuf, Query, RECENT_DIFFERENCES, ROUTES, Raw, SERVED_CHECK_EVERY,
    Value, VecDeque, block_runs, json, pipeline_child, pipeline_run, pipeline_runs, read_rows,
    schedule_runs, unsupported,
};

#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
pub(crate) struct Counts {
    equal: u64,
    /// Equal once read again: the rows changed between the server's read and the gateway's.
    equal_after_reread: u64,
    different: u64,
    failed: u64,
    /// Answers the server refused (401 or 403): their data is not compared.
    refused: u64,
    /// The gateway's own allow or refuse against the server's (`gateway_auth.rs`).
    decisions_agree: u64,
    decisions_disagree: u64,
    decisions_failed: u64,
    /// Answered by the gateway itself (--serve).
    served: u64,
    /// Queries the gateway does not answer yet (unsupported).
    unsupported: u64,
    /// Comparisons left out because as many were already running
    /// (`MAGE_GATEWAY_SHADOW_CONCURRENCY`): shadow reads never pile up under load.
    skipped: u64,
}

/// The server's answer read again, for the same request; None when it did not answer 200.
pub type Reread = Box<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Vec<u8>>> + Send>>
        + Send
        + Sync,
>;

pub(crate) const REREADS: u32 = 2;

/// Comparisons running at once by default.
pub(crate) const COMPARISONS: usize = 4;

pub(crate) const REREAD_AFTER: std::time::Duration = std::time::Duration::from_millis(100);

pub struct Shadow {
    metadata: Metadata,
    routes: Vec<String>,
    auth: Option<crate::gateway_auth::AuthSettings>,
    /// Routes the gateway answers itself when its decision allows the read (--serve).
    serve: Vec<String>,
    /// The project's folder (`MAGE_GATEWAY_REPO_PATH`), for the pipelines' names and tags.
    repo_path: Option<PathBuf>,
    /// `HIDE_API_TRIGGER_TOKEN`, as the server reads it (`MAGE_GATEWAY_HIDE_API_TRIGGER_TOKEN`).
    hide_token: bool,
    /// Where the server keeps run logs (`MAGE_GATEWAY_LOGS_DIR`); None when they are kept
    /// elsewhere (S3, GCS), which the gateway leaves to the server.
    logs_dir: Option<String>,
    /// The scheduler's decisions in shadow (`MAGE_GATEWAY_SCHEDULER_SHADOW=1`).
    scheduler: Option<crate::gateway_scheduler::SchedulerShadow>,
    /// Comparisons running at once.
    comparisons: std::sync::Arc<tokio::sync::Semaphore>,
    counts: Mutex<BTreeMap<String, Counts>>,
    differences: Mutex<VecDeque<Value>>,
    /// Every API read's authorization decided from the recorded policies and compared with
    /// the server's (`MAGE_GATEWAY_AUTHZ_SHADOW=1`, `gateway_policy.rs`), by resource and action.
    authorization: bool,
    authz_counts: Mutex<BTreeMap<String, AuthzCounts>>,
}

#[derive(Debug, Default, Clone, Copy, serde::Serialize)]
pub(crate) struct AuthzCounts {
    agree: u64,
    disagree: u64,
    /// Refused by the gateway itself, without the server (`MAGE_GATEWAY_AUTHZ=enforce`).
    refused: u64,
    /// The matrix has no rule for the mode, or the decision needs what it does not record
    /// (user permissions on).
    uncovered: u64,
    failed: u64,
}

/// The gateway's authorization decision for a request (`Shadow::authorize`).
pub struct Decision {
    pub action: &'static str,
    pub allowed: bool,
    pub attributes: Vec<String>,
    pub key: String,
    pub names: Vec<String>,
    pub resource: String,
    pub role: &'static str,
}

impl Shadow {
    #[cfg(test)]
    pub fn new(
        metadata: Metadata,
        routes: Vec<String>,
        auth: Option<crate::gateway_auth::AuthSettings>,
    ) -> Result<Shadow, String> {
        Shadow::serving(metadata, routes, auth, Vec::new())
    }

    pub fn serving(
        metadata: Metadata,
        routes: Vec<String>,
        auth: Option<crate::gateway_auth::AuthSettings>,
        serve: Vec<String>,
    ) -> Result<Shadow, String> {
        for route in &serve {
            if !routes.contains(route) {
                return Err(format!("--serve {route} needs --shadow {route} too."));
            }
        }
        if !serve.is_empty() && auth.is_none() {
            return Err("--serve needs the server's authentication settings \
                        (MAGE_GATEWAY_REQUIRE_AUTHENTICATION, MAGE_GATEWAY_CLIENT_ID)."
                .to_string());
        }
        for route in &routes {
            if !ROUTES.contains(&route.as_str()) {
                return Err(format!(
                    "No shadow read for {route}; there are {}.",
                    ROUTES.join(", ")
                ));
            }
        }
        Ok(Shadow {
            metadata,
            routes,
            auth,
            serve,
            repo_path: std::env::var("MAGE_GATEWAY_REPO_PATH")
                .ok()
                .map(PathBuf::from),
            hide_token: std::env::var("MAGE_GATEWAY_HIDE_API_TRIGGER_TOKEN").as_deref() == Ok("1"),
            logs_dir: std::env::var("MAGE_GATEWAY_LOGS_DIR")
                .ok()
                .filter(|d| !d.is_empty()),
            comparisons: std::sync::Arc::new(tokio::sync::Semaphore::new(
                std::env::var("MAGE_GATEWAY_SHADOW_CONCURRENCY")
                    .ok()
                    .and_then(|n| n.parse::<usize>().ok())
                    .filter(|n| *n > 0)
                    .unwrap_or(COMPARISONS),
            )),
            scheduler: (std::env::var("MAGE_GATEWAY_SCHEDULER_SHADOW").as_deref() == Ok("1")
                && std::env::var("MAGE_GATEWAY_REPO_PATH").is_ok())
            .then(|| {
                let grace = std::env::var("MAGE_GATEWAY_SCHEDULER_GRACE_SECONDS")
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(120);
                crate::gateway_scheduler::SchedulerShadow::new(chrono::Duration::seconds(grace))
            }),
            counts: Mutex::new(BTreeMap::new()),
            differences: Mutex::new(VecDeque::new()),
            authorization: std::env::var("MAGE_GATEWAY_AUTHZ_SHADOW").as_deref() == Ok("1")
                || crate::gateway_policy::enforce(),
            authz_counts: Mutex::new(BTreeMap::new()),
        })
    }

    /// The shadowed route a request is, when it is one.
    pub fn route_for(&self, method: &hyper::Method, path: &str) -> Option<&'static str> {
        if method != hyper::Method::GET {
            return None;
        }
        let enabled = |route: &str| self.routes.iter().any(|r| r == route);
        let path = path.trim_end_matches('/');
        if path == "/api/block_runs" && enabled("block_runs") {
            return Some("block_runs");
        }
        if enabled("monitor_stats") && crate::gateway_monitor::stats_type(path).is_some() {
            return Some("monitor_stats");
        }
        if (path == "/api/pipeline_runs" || schedule_runs(path).is_some())
            && enabled("pipeline_runs")
        {
            return Some("pipeline_runs");
        }
        if enabled("logs") && pipeline_child(path, "logs").is_some() {
            return Some("logs");
        }
        if enabled("pipeline_schedules")
            && (path == "/api/pipeline_schedules"
                || pipeline_child(path, "pipeline_schedules").is_some())
        {
            return Some("pipeline_schedules");
        }
        let run = path.strip_prefix("/api/pipeline_runs/")?;
        (enabled("pipeline_run") && !run.is_empty() && run.bytes().all(|b| b.is_ascii_digit()))
            .then_some("pipeline_run")
    }

    /// Compares the server's answer with the gateway's own and counts the outcome.
    /// Compares the server's answer with the gateway's own and counts the outcome. Rows
    /// change between the two reads while runs run, so a difference is read again from both,
    /// up to REREADS times, before it counts.
    pub async fn compare(
        &self,
        route: &'static str,
        path: &str,
        query: &str,
        served: &[u8],
        headers: &hyper::HeaderMap,
        reread: Reread,
    ) {
        // MageML answers a refusal with 200 and an error: its code says which.
        let error_code = serde_json::from_slice::<Value>(served).ok().and_then(|v| {
            v.get("error")
                .map(|e| e.get("code").and_then(Value::as_i64).unwrap_or(0))
        });
        let refused = matches!(error_code, Some(401 | 403));
        if let Some(settings) = &self.auth
            && (error_code.is_none() || refused)
        {
            let decided = self.decide(settings, route, path, query, headers).await;
            let mut counts = self
                .counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = counts.entry(route.to_string()).or_default();
            match decided {
                Ok(Some(allowed)) if allowed != refused => entry.decisions_agree += 1,
                Ok(Some(allowed)) => {
                    entry.decisions_disagree += 1;
                    drop(counts);
                    self.note(
                        route,
                        json!({"route": route, "query": query, "decision": {
                            "server": if refused { "refused" } else { "allowed" },
                            "gateway": if allowed { "allowed" } else { "refused" },
                        }}),
                    );
                }
                Ok(None) => {}
                Err(error) => {
                    entry.decisions_failed += 1;
                    drop(counts);
                    self.note(
                        route,
                        json!({"route": route, "query": query, "decision_failed": error}),
                    );
                }
            }
        }
        if error_code.is_none() && unsupported(route, query, self.repo_path.as_deref()).is_some() {
            let mut counts = self
                .counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            counts.entry(route.to_string()).or_default().unsupported += 1;
            return;
        }
        if error_code.is_some() {
            if refused {
                let mut counts = self
                    .counts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                counts.entry(route.to_string()).or_default().refused += 1;
            }
            return;
        }
        let mut served = served.to_vec();
        let mut attempt = 0;
        let mut unsupported_rows = false;
        let outcome = loop {
            let pair = match serde_json::from_slice::<Value>(&served) {
                Ok(served) => match self.answer(route, path, query).await {
                    Ok(own) => Ok((served, own)),
                    Err(error) => Err(error),
                },
                Err(error) => Err(format!("The server's answer is not JSON: {error}")),
            };
            match pair {
                Ok((served, own)) if same_answer(route, &served, &own) => break Ok(attempt),
                Ok(pair) if attempt == REREADS => break Err(Some(pair)),
                Ok(_) => {}
                // Found unsupported only on reading the rows (a trigger's schedule).
                Err(error) if error.starts_with(crate::gateway_schedules::UNSUPPORTED) => {
                    unsupported_rows = true;
                    break Err(None);
                }
                Err(error) => {
                    self.note(
                        route,
                        json!({"route": route, "query": query, "failed": error}),
                    );
                    break Err(None);
                }
            }
            attempt += 1;
            tokio::time::sleep(REREAD_AFTER).await;
            match reread().await {
                Some(again) => served = again,
                None => break Err(None),
            }
        };
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = counts.entry(route.to_string()).or_default();
        match outcome {
            Ok(0) => entry.equal += 1,
            Ok(_) => entry.equal_after_reread += 1,
            Err(None) if unsupported_rows => entry.unsupported += 1,
            Err(None) => entry.failed += 1,
            Err(Some((served, own))) => {
                entry.different += 1;
                drop(counts);
                self.note(route, json!({"route": route, "query": query, "difference": first_difference(&served, &own)}));
            }
        }
    }

    /// The gateway's own answer for a request it serves: Some when the route is served and
    /// its decision allows the read; None sends the request to the server, which answers
    /// refusals and anything the gateway cannot answer as it always has.
    pub async fn serve(
        &self,
        route: &'static str,
        path: &str,
        query: &str,
        headers: &hyper::HeaderMap,
    ) -> Option<Value> {
        let settings = self.auth.as_ref()?;
        if !self.serve.iter().any(|r| r == route) {
            return None;
        }
        if unsupported(route, query, self.repo_path.as_deref()).is_some() {
            return None;
        }
        match self.decide(settings, route, path, query, headers).await {
            Ok(Some(true)) => {}
            _ => return None,
        }
        let own = self.answer(route, path, query).await.ok()?;
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        counts.entry(route.to_string()).or_default().served += 1;
        Some(own)
    }

    /// Whether the gateway would serve the request: the caller as the middleware finds it,
    /// then `has_at_least_viewer_role` on the pipeline the route reads, or the project. None
    /// when there is nothing to decide (a run that does not exist).
    async fn decide(
        &self,
        settings: &crate::gateway_auth::AuthSettings,
        route: &str,
        path: &str,
        query: &str,
        headers: &hyper::HeaderMap,
    ) -> Result<Option<bool>, String> {
        use crate::gateway_auth::{Caller, Entity, caller, may_view};
        let query = Query::parse(query);
        let user = match caller(&self.metadata, settings, headers, &query.0).await? {
            Caller::Open => return Ok(Some(true)),
            // Both routes take the private scope only.
            Caller::Public | Caller::Refused(_) => return Ok(Some(false)),
            Caller::User(user) => user,
        };
        // Lists whose items the server authorizes each on its own pipeline: the triggers
        // list, and the runs list without a pipeline_uuid (PipelineRunPolicy.entity). One
        // item the user may not view refuses the whole answer, so a user kept from any
        // pipeline with triggers (or runs) is left to the server.
        let per_item = match route {
            "pipeline_schedules" => Some("SELECT DISTINCT pipeline_uuid FROM pipeline_schedule"),
            "pipeline_runs" if query.get("pipeline_uuid").is_none() => {
                Some("SELECT DISTINCT pipeline_uuid FROM pipeline_run")
            }
            _ => None,
        };
        if let Some(pipelines_sql) = per_item {
            let viewer = crate::gateway_auth::viewer(&self.metadata, settings, user).await?;
            if !viewer.may_view(Entity::Project) {
                return Ok(Some(false));
            }
            if viewer.sees_everything() {
                return Ok(Some(true));
            }
            let pipelines = read_rows(&self.metadata, pipelines_sql, &[]).await?;
            let all = pipelines.iter().all(|row| match row.first() {
                Some(Raw::Text(uuid)) => viewer.may_view(Entity::Pipeline(uuid)),
                _ => true,
            });
            return Ok(all.then_some(true));
        }
        let pipeline = match route {
            // MonitorStatPolicy: has_at_least_viewer_role on the project.
            "monitor_stats" => None,
            "logs" => pipeline_child(path, "logs"),
            "block_runs" | "pipeline_runs" => query.get("pipeline_uuid").map(str::to_string),
            "pipeline_run" => {
                let id = path
                    .trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .unwrap_or_default();
                let id = id
                    .parse::<i64>()
                    .map_err(|_| format!("{path} names no run"))?;
                let rows = read_rows(
                    &self.metadata,
                    "SELECT pipeline_uuid FROM pipeline_run WHERE id = {1}",
                    &[Raw::Int(id)],
                )
                .await?;
                match rows.first().and_then(|r| r.first()) {
                    Some(Raw::Text(uuid)) => Some(uuid.clone()),
                    Some(_) => None,
                    None => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        let entity = match &pipeline {
            Some(uuid) => Entity::Pipeline(uuid),
            None => Entity::Project,
        };
        may_view(&self.metadata, settings, user, entity)
            .await
            .map(Some)
    }

    fn note(&self, route: &str, difference: Value) {
        crate::log::warn(&format!(
            "Gateway shadow read of {route} differs: {difference}"
        ));
        let mut recent = self
            .differences
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if recent.len() == RECENT_DIFFERENCES {
            recent.pop_front();
        }
        recent.push_back(difference);
    }

    /// Whether every API read's authorization is compared with the server's.
    pub fn shadows_authorization(&self) -> bool {
        self.authorization && self.auth.is_some()
    }

    /// The gateway's decision for an API request, from the recorded policies: None when
    /// it has none (another kind of request, a caller it cannot place, a rule it does not
    /// record), each such case counted under the request's resource and action.
    pub async fn authorize(
        &self,
        method: &hyper::Method,
        path: &str,
        query: &str,
        headers: &hyper::HeaderMap,
        payload: &[u8],
    ) -> Option<Decision> {
        use crate::gateway_auth::{Caller, caller, viewer};
        use crate::gateway_policy::{checked_names, matrix, mode, payload_attributes};

        let settings = self.auth.as_ref()?;
        let (resource, action) = matrix().target_for(method, path)?;
        let key = format!("{resource} {action}");
        // Policies with user permissions on read entity grants the matrix does not record.
        if crate::gateway_policy::user_permissions() {
            self.count_authz(&key, |c| &mut c.uncovered);
            return None;
        }
        let parsed = Query::parse(query);
        let role = match caller(&self.metadata, settings, headers, &parsed.0).await {
            Ok(Caller::Open) => return None,
            Ok(Caller::Public) => "anonymous",
            // The middleware answers these before any policy.
            Ok(Caller::Refused(_)) => return None,
            Ok(Caller::User(user)) => {
                if let Ok(viewer) = viewer(&self.metadata, settings, user).await {
                    viewer.role()
                } else {
                    self.count_authz(&key, |c| &mut c.failed);
                    return None;
                }
            }
            Err(_) => {
                self.count_authz(&key, |c| &mut c.failed);
                return None;
            }
        };
        let names: Vec<String> = checked_names(&parsed.0)
            .into_iter()
            .map(str::to_string)
            .collect();
        let Some(attributes) = payload_attributes(payload) else {
            self.count_authz(&key, |c| &mut c.uncovered);
            return None;
        };
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let attribute_refs: Vec<&str> = attributes.iter().map(String::as_str).collect();
        let Some(allowed) =
            matrix().decide_write(&resource, action, mode(), role, &name_refs, &attribute_refs)
        else {
            self.count_authz(&key, |c| &mut c.uncovered);
            return None;
        };
        Some(Decision {
            action,
            allowed,
            attributes,
            key,
            names,
            resource,
            role,
        })
    }

    fn count_authz(&self, key: &str, field: fn(&mut AuthzCounts) -> &mut u64) {
        let mut counts = self
            .authz_counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *field(counts.entry(key.to_string()).or_default()) += 1;
    }

    /// A request the gateway refused itself (`MAGE_GATEWAY_AUTHZ=enforce`).
    pub fn count_refused(&self, decision: &Decision) {
        self.count_authz(&decision.key, |c| &mut c.refused);
    }

    /// The gateway's decision for an API request against the server's answer to it.
    pub async fn compare_authorization(
        &self,
        method: &hyper::Method,
        path: &str,
        query: &str,
        headers: &hyper::HeaderMap,
        payload: &[u8],
        served: &[u8],
    ) {
        let Some(server) = crate::gateway_policy::server_decision(served) else {
            return;
        };
        let Some(decision) = self.authorize(method, path, query, headers, payload).await else {
            return;
        };
        if decision.allowed == server {
            self.count_authz(&decision.key, |c| &mut c.agree);
        } else {
            self.count_authz(&decision.key, |c| &mut c.disagree);
            self.note(
                "authorization",
                json!({"authorization": decision.key, "role": decision.role,
                       "query": decision.names, "attributes": decision.attributes,
                       "server": if server { "allowed" } else { "refused" },
                       "gateway": if decision.allowed { "allowed" } else { "refused" }}),
            );
        }
    }

    /// Whether this served answer is one of those compared with the server's.
    pub fn check_served(&self, route: &str) -> bool {
        let counts = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        counts
            .get(route)
            .is_some_and(|c| c.served % SERVED_CHECK_EVERY == 1)
    }

    pub fn report(&self) -> Value {
        let counts = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let recent: Vec<Value> = self
            .differences
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect();
        let mut report = json!({"routes": counts, "recent_differences": recent});
        if self.shadows_authorization() {
            report["authorization"] = json!(
                self.authz_counts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            );
        }
        if let Some(scheduler) = &self.scheduler {
            report["scheduler"] = scheduler.report();
        }
        report
    }

    /// A place for one more comparison, or None, counted as skipped, when as many as
    /// allowed are running.
    pub fn comparison_permit(&self, route: &str) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let permit = self.comparisons.clone().try_acquire_owned().ok();
        if permit.is_none() {
            let mut counts = self
                .counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            counts.entry(route.to_string()).or_default().skipped += 1;
        }
        permit
    }

    /// Whether the scheduler's decisions are shadowed.
    pub fn shadows_scheduler(&self) -> bool {
        self.scheduler.is_some()
    }

    /// One look at the triggers and their runs (`gateway_scheduler.rs`).
    pub async fn scheduler_tick(&self) {
        let (Some(scheduler), Some(repo)) = (&self.scheduler, &self.repo_path) else {
            return;
        };
        if let Err(error) = scheduler
            .tick(&self.metadata, repo, chrono::Utc::now())
            .await
        {
            crate::log::warn(&format!("Gateway scheduler shadow failed: {error}"));
            scheduler.failed();
        }
    }

    async fn answer(&self, route: &str, path: &str, query: &str) -> Result<Value, String> {
        match route {
            "logs" => {
                let repo = self.repo_path.as_deref().ok_or("no repository path")?;
                let logs_dir = self.logs_dir.as_deref().ok_or_else(|| {
                    format!(
                        "{}logs kept elsewhere than on the server's disk",
                        crate::gateway_schedules::UNSUPPORTED
                    )
                })?;
                let pipeline = pipeline_child(path, "logs").ok_or("no pipeline")?;
                let lister = crate::gateway_logs::LogLister {
                    metadata: &self.metadata,
                    repo_path: repo,
                    logs_dir,
                    pipeline: &pipeline,
                };
                crate::gateway_logs::pipeline_logs(&lister, query).await
            }
            "pipeline_schedules" => {
                let repo = self.repo_path.as_deref().ok_or("no repository path")?;
                let pipeline = pipeline_child(path, "pipeline_schedules");
                if let Some(uuid) = &pipeline
                    && !repo
                        .join("pipelines")
                        .join(uuid)
                        .join("metadata.yaml")
                        .is_file()
                {
                    // The server answers a pipeline it cannot load with an error.
                    return Err(format!(
                        "{}no pipeline {uuid}",
                        crate::gateway_schedules::UNSUPPORTED
                    ));
                }
                let lister = crate::gateway_schedules::Lister {
                    metadata: &self.metadata,
                    repo_path: repo,
                    pipeline: pipeline.as_deref(),
                    hide_token: self.hide_token,
                    now: chrono::Utc::now(),
                };
                crate::gateway_schedules::pipeline_schedules(&lister, query).await
            }
            "block_runs" => block_runs(&self.metadata, &Query::parse(query)).await,
            "monitor_stats" => {
                let repo = self.repo_path.as_deref().ok_or("no repository path")?;
                crate::gateway_monitor::monitor_stats(
                    &self.metadata,
                    repo,
                    path,
                    &Query::parse(query),
                )
                .await
            }
            "pipeline_runs" => {
                let repo = self.repo_path.as_deref().ok_or("no repository path")?;
                let schedule = schedule_runs(path);
                if let Some(id) = schedule {
                    let found = read_rows(
                        &self.metadata,
                        "SELECT id FROM pipeline_schedule WHERE id = {1}",
                        &[Raw::Int(id)],
                    )
                    .await?;
                    if found.is_empty() {
                        // The server answers a trigger that does not exist with an error.
                        return Err(format!(
                            "{}no trigger {id}",
                            crate::gateway_schedules::UNSUPPORTED
                        ));
                    }
                }
                pipeline_runs(&self.metadata, repo, &Query::parse(query), schedule).await
            }
            "pipeline_run" => {
                let id = path
                    .trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .and_then(|id| id.parse::<i64>().ok())
                    .ok_or_else(|| format!("{path} names no run"))?;
                let found = pipeline_run(&self.metadata, id).await?;
                if Query::parse(query).get("_format") == Some("with_basic_details") {
                    return Ok(run_basic_details(&found["pipeline_run"]));
                }
                Ok(found)
            }
            _ => Err(format!("No shadow read for {route}.")),
        }
    }
}

/// The run page's poll: `PipelineRunPresenter`'s `with_basic_details`. `error` is why the run
/// failed before any block ran (I-938): its metrics' error message, null without one, as the
/// server answers.
pub(crate) fn run_basic_details(run: &Value) -> Value {
    json!({"pipeline_run": {
        "error": run["metrics"]["error"]["message"].clone(),
        "execution_date": run["execution_date"],
        "id": run["id"],
        "status": run["status"],
    }, "metadata": null})
}

/// Whether the server's answer and the gateway's are the same. Monitor stats' means can
/// differ in the last bits (`gateway_monitor::close`).
pub(crate) fn same_answer(route: &str, served: &Value, own: &Value) -> bool {
    if route == "monitor_stats" {
        return crate::gateway_monitor::close(served, own);
    }
    served == own
}

/// Where two answers first differ, as a path and the two values.
pub(crate) fn first_difference(served: &Value, own: &Value) -> Value {
    fn walk(path: &str, a: &Value, b: &Value) -> Option<Value> {
        match (a, b) {
            (Value::Object(x), Value::Object(y)) => {
                let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
                keys.into_iter().find_map(|k| {
                    walk(
                        &format!("{path}.{k}"),
                        x.get(k).unwrap_or(&Value::Null),
                        y.get(k).unwrap_or(&Value::Null),
                    )
                    .or_else(|| (x.contains_key(k) != y.contains_key(k)).then(|| json!({"path": format!("{path}.{k}"), "server": x.contains_key(k), "gateway": y.contains_key(k)})))
                })
            }
            (Value::Array(x), Value::Array(y)) if x.len() == y.len() => x
                .iter()
                .zip(y)
                .enumerate()
                .find_map(|(i, (a, b))| walk(&format!("{path}[{i}]"), a, b)),
            _ if a == b => None,
            _ => Some(json!({"path": path, "server": a, "gateway": b})),
        }
    }
    walk(&String::from("$"), served, own).unwrap_or(Value::Null)
}
