//! GET `/api/pipeline_runs`: the runs list with its filters.

use super::{
    BLOCK_RUN_FIELDS, BTreeMap, DEFAULT_LIMIT, Kind, Map, Metadata, PipelineConfig, Query,
    RUN_EXECUTION_DATE, RUN_FIELDS, RUN_ID, Raw, Value, json, object, pipeline_config,
    pipeline_names, read_rows, same_raw,
};

/// Why the gateway does not answer a GET `/api/pipeline_runs` query yet; None when it does.
/// It answers the runs pages' queries: filters by pipeline, status, backfill and trigger
/// scope, an order, pages, tags and the pipelines' names.
pub(crate) fn pipeline_runs_unsupported(
    query: &str,
    repo_path: Option<&std::path::Path>,
) -> Option<&'static str> {
    let query = Query::parse(query);
    if repo_path.is_none() {
        return Some("no repository path (or the project platform)");
    }
    for key in [
        "pipeline_tag[]",
        "pipeline_type",
        "global_data_product_uuid",
    ] {
        if query.get(key).is_some() {
            return Some("a filter the gateway does not read");
        }
    }
    if query.get("status") == Some("last_run_failed") {
        return Some("last_run_failed");
    }
    // `false` reads as False, which is not None: the retries are grouped, unfiltered.
    if query.0.get("pipeline_uuid").is_some_and(|v| v == "false") {
        return Some("pipeline_uuid=false");
    }
    if query.get("_limit") == Some("0") {
        return Some("_limit=0");
    }
    None
}

/// GET `/api/pipeline_runs` as `PipelineRunResource` and its LIST presenter answer it.
pub(crate) async fn pipeline_runs(
    metadata: &Metadata,
    repo_path: &std::path::Path,
    query: &Query,
    schedule: Option<i64>,
) -> Result<Value, String> {
    let limit = match query.get("_limit") {
        Some(text) => text.parse::<i64>().map_err(|_| format!("_limit {text}"))?,
        None => DEFAULT_LIMIT,
    };
    let offset = match query.get("_offset") {
        Some(text) => text.parse::<i64>().map_err(|_| format!("_offset {text}"))?,
        None => 0,
    };
    let selection = RunSelection::new(metadata, repo_path, query, schedule)?;
    let count = read_rows(
        metadata,
        &format!("SELECT count(*) {}", selection.from),
        &selection.params,
    )
    .await?;
    let count = match count.first().and_then(|r| r.first()) {
        Some(Raw::Int(n)) => *n,
        _ => 0,
    };
    let rows = read_rows(
        metadata,
        &format!(
            "{} ORDER BY {} LIMIT {} OFFSET {}",
            selection.select(""),
            selection.order,
            limit + 1,
            offset
        ),
        &selection.params,
    )
    .await?;
    // A run and its retries share an execution date, and a page shows them together
    // unless told not to.
    let grouped = count >= 1
        && !rows.is_empty()
        && query.get("disable_retries_grouping").is_none()
        && (query.get("pipeline_uuid").is_some() || schedule.is_some());
    let has_next = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
    let page: Vec<Vec<Raw>> = rows
        .into_iter()
        .take(usize::try_from(limit.max(0)).unwrap_or(0))
        .collect();
    let rows = if grouped {
        selection.with_whole_dates(page).await?
    } else {
        page
    };

    let mut blocks_by_run = block_runs(metadata, &rows).await?;
    let tags = query.get("include_pipeline_tags").is_some();
    let types = query.get("include_pipeline_type").is_some();
    let runs = rows
        .into_iter()
        .map(|raws| {
            let id = match raws[RUN_ID] {
                Raw::Int(id) => id,
                _ => 0,
            };
            let blocks = blocks_by_run.remove(&id).unwrap_or_default();
            run_value(raws, blocks, repo_path, tags, types)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut meta = Map::new();
    meta.insert("count".into(), Value::from(count));
    meta.insert("next".into(), Value::Bool(has_next));
    if query.get("include_pipeline_uuids").is_some() {
        meta.insert(
            "pipeline_uuids".into(),
            Value::Array(pipeline_names(repo_path)),
        );
    }
    Ok(json!({ "pipeline_runs": runs, "metadata": meta }))
}

/// The runs a list shows: its FROM and WHERE, their parameters, its order, and the
/// columns each row reads.
struct RunSelection<'a> {
    metadata: &'a Metadata,
    from: String,
    params: Vec<Raw>,
    order: String,
    columns: String,
}

impl<'a> RunSelection<'a> {
    fn new(
        metadata: &'a Metadata,
        repo_path: &std::path::Path,
        query: &Query,
        schedule: Option<i64>,
    ) -> Result<RunSelection<'a>, String> {
        let mut filters = vec!["s.global_data_product_uuid IS NULL".to_string()];
        let mut params: Vec<Raw> = Vec::new();
        let param = |raw: Raw, params: &mut Vec<Raw>| {
            params.push(raw);
            format!("{{{}}}", params.len())
        };
        if query.get("include_all_pipeline_schedules").is_none() {
            let p = param(Raw::Text(repo_path.display().to_string()), &mut params);
            filters.push(format!("(s.repo_path = {p} OR s.repo_path IS NULL)"));
        }
        if let Some(backfill) = query.get("backfill_id") {
            let id = backfill
                .parse::<i64>()
                .map_err(|_| format!("backfill_id {backfill}"))?;
            let p = param(Raw::Int(id), &mut params);
            filters.push(format!("r.backfill_id = {p}"));
        }
        if let Some(pipeline) = query.get("pipeline_uuid") {
            let p = param(Raw::Text(pipeline.to_string()), &mut params);
            filters.push(format!("r.pipeline_uuid = {p}"));
        }
        // GET /api/pipeline_schedules/<id>/pipeline_runs.
        if let Some(id) = schedule {
            let p = param(Raw::Int(id), &mut params);
            filters.push(format!("r.pipeline_schedule_id = {p}"));
        }
        let list = |text: &str| text.split(',').map(str::to_string).collect::<Vec<_>>();
        if let Some(uuids) = query.get("pipeline_uuid[]") {
            let ps: Vec<String> = list(uuids)
                .into_iter()
                .map(|u| param(Raw::Text(u), &mut params))
                .collect();
            filters.push(format!("r.pipeline_uuid IN ({})", ps.join(", ")));
        }
        // Statuses are stored by member name.
        let status_text = match metadata {
            Metadata::Postgres(_) => "CAST(r.status AS TEXT)",
            Metadata::Sqlite(_) => "r.status",
        };
        if let Some(status) = query.get("status") {
            let p = param(Raw::Text(status.to_uppercase()), &mut params);
            filters.push(format!("{status_text} = {p}"));
        }
        if let Some(statuses) = query.get("status[]") {
            let ps: Vec<String> = list(statuses)
                .into_iter()
                .map(|s| param(Raw::Text(s.to_uppercase()), &mut params))
                .collect();
            filters.push(format!("{status_text} IN ({})", ps.join(", ")));
        }
        // get_query_timestamps: Unix seconds as a UTC time without a zone, compared with
        // created_at; SQLite compares SQLAlchemy's text of it.
        for (key, operator) in [("start_timestamp", ">="), ("end_timestamp", "<=")] {
            if let Some(text) = query.get(key) {
                let seconds = text.parse::<i64>().map_err(|_| format!("{key} {text}"))?;
                let at =
                    chrono::DateTime::from_timestamp(seconds, 0).ok_or(format!("{key} {text}"))?;
                let raw = match metadata {
                    Metadata::Sqlite(_) => {
                        Raw::Text(at.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
                    }
                    Metadata::Postgres(_) => Raw::Time(at),
                };
                let p = param(raw, &mut params);
                filters.push(format!("r.created_at {operator} {p}"));
            }
        }
        let order = match query.get("order_by[]") {
            Some(order_by) => run_order(order_by)?,
            None => "r.execution_date DESC, r.id DESC".to_string(),
        };
        let columns: Vec<String> = RUN_FIELDS
            .iter()
            .map(|(name, kind)| match (metadata, kind) {
                (Metadata::Postgres(_), Kind::Enum | Kind::Json) => {
                    format!("CAST(r.{name} AS TEXT)")
                }
                _ => format!("r.{name}"),
            })
            .collect();
        let schedule_type = match metadata {
            Metadata::Postgres(_) => "CAST(s.schedule_type AS TEXT)",
            Metadata::Sqlite(_) => "s.schedule_type",
        };
        Ok(RunSelection {
            metadata,
            from: format!(
                "FROM pipeline_run r JOIN pipeline_schedule s ON r.pipeline_schedule_id = s.id \
                 WHERE {}",
                filters.join(" AND ")
            ),
            params,
            order,
            columns: format!(
                "{}, s.name, s.token, {schedule_type}, s.repo_path",
                columns.join(", ")
            ),
        })
    }

    /// `SELECT` of every column a run row reads, with `condition` added to the filters.
    fn select(&self, condition: &str) -> String {
        format!("SELECT {} {}{condition}", self.columns, self.from)
    }

    /// The condition for runs of an execution date, with its parameter after `params`.
    fn same_date(date: &Raw, params: &mut Vec<Raw>) -> String {
        match date {
            Raw::Null => "r.execution_date IS NULL".to_string(),
            date => {
                params.push(date.clone());
                format!("r.execution_date = {{{}}}", params.len())
            }
        }
    }

    /// A page with a run's retries together: a page that starts inside a date's runs
    /// leaves them to the page that starts them, and the date it ends on comes whole.
    async fn with_whole_dates(&self, page: Vec<Vec<Raw>>) -> Result<Vec<Vec<Raw>>, String> {
        let (Some(first), Some(last)) = (page.first(), page.last()) else {
            return Ok(page);
        };
        let mut first_params = self.params.clone();
        let condition = Self::same_date(&first[RUN_EXECUTION_DATE], &mut first_params);
        let first_of_date = read_rows(
            self.metadata,
            &format!(
                "SELECT r.id {} AND {condition} ORDER BY {} LIMIT 1",
                self.from, self.order
            ),
            &first_params,
        )
        .await?;
        let mut left_out = Vec::new();
        if !first_of_date
            .first()
            .is_some_and(|row| same_raw(&row[0], &first[RUN_ID]))
        {
            left_out.push(first[RUN_EXECUTION_DATE].clone());
        }
        let last = last[RUN_EXECUTION_DATE].clone();
        let whole = if left_out.iter().any(|d| same_raw(d, &last)) {
            Vec::new()
        } else {
            let mut last_params = self.params.clone();
            let condition = Self::same_date(&last, &mut last_params);
            read_rows(
                self.metadata,
                &format!(
                    "{} ORDER BY {}",
                    self.select(&format!(" AND {condition}")),
                    self.order
                ),
                &last_params,
            )
            .await?
        };
        left_out.push(last);
        Ok(page
            .into_iter()
            .filter(|row| {
                !left_out
                    .iter()
                    .any(|d| same_raw(d, &row[RUN_EXECUTION_DATE]))
            })
            .chain(whole)
            .collect())
    }
}

/// `order_by[]`: run columns, each ascending or descending.
fn run_order(order_by: &str) -> Result<String, String> {
    let mut parts = Vec::new();
    for term in order_by.split(',') {
        let mut words = term.trim().split(' ');
        let column = words.next().unwrap_or_default();
        let direction = words.next().unwrap_or("asc").to_lowercase();
        if !RUN_FIELDS.iter().any(|(name, _)| *name == column)
            || !matches!(direction.as_str(), "asc" | "desc")
        {
            return Err(format!("order_by[] {order_by}"));
        }
        parts.push(format!("r.{column} {}", direction.to_uppercase()));
    }
    Ok(parts.join(", "))
}

/// The block runs of the rows' runs, by run id, in id order.
async fn block_runs(
    metadata: &Metadata,
    rows: &[Vec<Raw>],
) -> Result<BTreeMap<i64, Vec<Value>>, String> {
    let ids: Vec<Raw> = rows
        .iter()
        .filter_map(|r| match r[RUN_ID] {
            Raw::Int(id) => Some(Raw::Int(id)),
            _ => None,
        })
        .collect();
    let mut blocks_by_run: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    if ids.is_empty() {
        return Ok(blocks_by_run);
    }
    let block_columns: Vec<String> = BLOCK_RUN_FIELDS
        .iter()
        .map(|(name, kind)| match (metadata, kind) {
            (Metadata::Postgres(_), Kind::Enum | Kind::Json) => format!("CAST({name} AS TEXT)"),
            _ => (*name).to_string(),
        })
        .collect();
    let placeholders: Vec<String> = (1..=ids.len()).map(|n| format!("{{{n}}}")).collect();
    let blocks = read_rows(
        metadata,
        &format!(
            "SELECT {} FROM block_run WHERE pipeline_run_id IN ({}) ORDER BY id",
            block_columns.join(", "),
            placeholders.join(", ")
        ),
        &ids,
    )
    .await?;
    for raws in blocks {
        let Raw::Int(run) = raws[3] else { continue };
        blocks_by_run
            .entry(run)
            .or_default()
            .push(Value::Object(object(BLOCK_RUN_FIELDS, raws)?));
    }
    Ok(blocks_by_run)
}

/// One run as the LIST presenter gives it, with its block runs and its trigger's name,
/// token and type.
fn run_value(
    mut raws: Vec<Raw>,
    blocks: Vec<Value>,
    repo_path: &std::path::Path,
    tags: bool,
    types: bool,
) -> Result<Value, String> {
    let extra = raws.split_off(RUN_FIELDS.len());
    let mut run = object(RUN_FIELDS, raws)?;
    let completed = blocks.iter().filter(|b| b["status"] == "completed").count();
    run.insert("block_runs_count".into(), Value::from(blocks.len()));
    run.insert("completed_block_runs_count".into(), Value::from(completed));
    run.insert("block_runs".into(), Value::Array(blocks));
    let text = |raw: &Raw| match raw {
        Raw::Text(v) => Value::String(v.clone()),
        _ => Value::Null,
    };
    run.insert("pipeline_schedule_name".into(), text(&extra[0]));
    run.insert("pipeline_schedule_token".into(), text(&extra[1]));
    run.insert(
        "pipeline_schedule_type".into(),
        match &extra[2] {
            Raw::Text(v) => Value::String(v.to_lowercase()),
            _ => Value::Null,
        },
    );
    run.insert("repo_path".into(), text(&extra[3]));
    // Both keys are in every item of the LIST format; null unless asked for.
    let uuid = run["pipeline_uuid"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let config = (tags || types).then(|| pipeline_config(repo_path, &uuid));
    let pick = |wanted: bool, get: fn(&PipelineConfig) -> Value| match (&config, wanted) {
        (Some(Some(config)), true) => get(config),
        _ => Value::Null,
    };
    run.insert(
        "pipeline_tags".into(),
        match &config {
            Some(found) if tags => super::pipelines::tags_of(found.as_ref()),
            _ => Value::Null,
        },
    );
    run.insert("pipeline_type".into(), pick(types, |c| c.kind.clone()));
    Ok(Value::Object(run))
}
