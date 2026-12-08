// pyo3 converts each Python argument into an owned value; taking it by value is its idiom.
#![allow(clippy::needless_pass_by_value)]

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

use crate::engine::{Table, DEFAULT_ORDER_CACHE_BYTES};
use crate::error::AtlasError;
use crate::view::ViewSpec;

fn to_python(error: AtlasError) -> PyErr {
    match error {
        AtlasError::Invalid(message) => PyValueError::new_err(message),
        AtlasError::Engine(message) => PyRuntimeError::new_err(message),
    }
}

fn json(value: &impl serde::Serialize) -> PyResult<String> {
    serde_json::to_string(value).map_err(|error| PyRuntimeError::new_err(error.to_string()))
}

/// A read-only table over one Parquet file. The path must come from a resolver that has
/// authorized the request; the class applies no permissions. Queries release the GIL.
#[pyclass(frozen)]
struct NativeTable {
    table: Table,
}

#[pymethods]
impl NativeTable {
    #[new]
    #[pyo3(signature = (path, order_cache_bytes = DEFAULT_ORDER_CACHE_BYTES))]
    fn new(py: Python<'_>, path: String, order_cache_bytes: usize) -> PyResult<Self> {
        let table = py
            .detach(|| Table::open(&path, order_cache_bytes))
            .map_err(to_python)?;
        Ok(NativeTable { table })
    }

    fn metadata(&self) -> PyResult<String> {
        json(&self.table.metadata())
    }

    fn count(&self, py: Python<'_>, view: String) -> PyResult<u64> {
        let view = ViewSpec::parse(&view).map_err(to_python)?;
        py.detach(|| self.table.count(&view)).map_err(to_python)
    }

    fn rows(
        &self,
        py: Python<'_>,
        view: String,
        offset: usize,
        limit: usize,
        columns: Vec<usize>,
    ) -> PyResult<String> {
        let view = ViewSpec::parse(&view).map_err(to_python)?;
        let rows = py
            .detach(|| self.table.rows(&view, offset, limit, &columns))
            .map_err(to_python)?;
        json(&rows)
    }

    #[pyo3(signature = (view, columns, bins = 24))]
    fn summaries(
        &self,
        py: Python<'_>,
        view: String,
        columns: Vec<usize>,
        bins: usize,
    ) -> PyResult<String> {
        let view = ViewSpec::parse(&view).map_err(to_python)?;
        let summaries = py
            .detach(|| self.table.summaries(&view, &columns, bins))
            .map_err(to_python)?;
        json(&summaries)
    }
}

/// Checks a Parquet file against a contract (JSON); returns the report as JSON. The counts
/// cover every row; `examples` caps the rows and values listed per violation.
#[pyfunction]
#[pyo3(signature = (path, contract, examples = 10))]
fn validate_contract(
    py: Python<'_>,
    path: String,
    contract: String,
    examples: usize,
) -> PyResult<String> {
    let report = py
        .detach(|| crate::contract::validate(&path, &contract, examples))
        .map_err(to_python)?;
    json(&report)
}

/// The drop rules (`on_violation: drop`) each row of a file breaks, as an Arrow C stream of
/// one text column, `_broken_rules`, empty for a row that breaks none; None when the
/// contract drops nothing.
#[pyfunction]
fn contract_broken_rows(
    py: Python<'_>,
    path: String,
    contract: String,
) -> PyResult<Option<ArrowFrame>> {
    py.detach(|| crate::contract::broken_rows(&path, &contract).map(|f| f.map(ArrowFrame::new)))
        .map_err(to_python)
}

/// Raises `ValueError` with the reason when a contract (JSON) is not valid.
#[pyfunction]
fn check_contract(contract: String) -> PyResult<()> {
    crate::contract::Contract::parse(&contract)
        .map(|_| ())
        .map_err(to_python)
}

/// A contract draft (JSON) with the columns, types and nullability of a Parquet file.
#[pyfunction]
fn infer_contract(py: Python<'_>, path: String, name: String) -> PyResult<String> {
    let draft = py
        .detach(|| crate::contract::infer(&path, &name))
        .map_err(to_python)?;
    json(&draft)
}

/// The changes (JSON) between two versions of a contract, and whether the new version
/// number fits them.
#[pyfunction]
fn contract_compatibility(old: String, new: String) -> PyResult<String> {
    json(&crate::contract::compatibility(&old, &new).map_err(to_python)?)
}

/// A CSV, TSV or JSON lines file converted to Parquet for Column Atlas (files.rs). The
/// answer is JSON: `{"as_text": null}` or the reason every column was read as text.
#[pyfunction]
fn convert_text_table(py: Python<'_>, source: String, target: String) -> PyResult<String> {
    let result = py
        .detach(|| crate::files::convert_text_table(&source, &target))
        .map_err(to_python)?;
    json(&result)
}

/// Column profiles of a Parquet file (JSON), for monitoring: missing values, bin counts
/// of numeric columns, frequent values, temporal ranges.
#[pyfunction]
fn profile_columns(py: Python<'_>, path: String, request: String) -> PyResult<String> {
    let result = py
        .detach(|| crate::monitor::profile(&path, &request))
        .map_err(to_python)?;
    json(&result)
}

/// A monitor's checks (JSON) for a profile against a baseline profile.
#[pyfunction]
#[pyo3(signature = (monitor, current, baseline=None, execution_date=None))]
fn compare_profiles(
    monitor: String,
    current: String,
    baseline: Option<String>,
    execution_date: Option<String>,
) -> PyResult<String> {
    let result = crate::monitor::compare(
        &monitor,
        &current,
        baseline.as_deref(),
        execution_date.as_deref(),
    )
    .map_err(to_python)?;
    json(&result)
}

/// Two outputs of a block compared (change previews): schema, then rows by key (JSON).
#[pyfunction]
fn diff_outputs(
    py: Python<'_>,
    baseline: String,
    candidate: String,
    request: String,
) -> PyResult<String> {
    let result = py
        .detach(|| crate::diff::diff(&baseline, &candidate, &request))
        .map_err(to_python)?;
    json(&result)
}

/// One rolling baseline record (JSON) from earlier runs' records.
#[pyfunction]
fn merge_monitor_records(records: String) -> PyResult<String> {
    json(&crate::monitor::merge(&records).map_err(to_python)?)
}

/// The performance metrics (JSON) of a monitor's labeled rows in a Parquet file.
#[pyfunction]
fn monitor_performance(py: Python<'_>, monitor: String, path: String) -> PyResult<String> {
    let result = py
        .detach(|| crate::monitor::performance(&monitor, &path))
        .map_err(to_python)?;
    json(&result)
}

/// A frame for Python by the Arrow C stream interface (`__arrow_c_stream__`), read once:
/// `polars.DataFrame(frame)` and `pyarrow.table(frame)` take its columns without a copy.
#[pyclass(frozen)]
struct ArrowFrame {
    stream: std::sync::Mutex<Option<polars_arrow::ffi::ArrowArrayStream>>,
}

impl ArrowFrame {
    fn new(frame: polars::prelude::DataFrame) -> Self {
        ArrowFrame {
            stream: std::sync::Mutex::new(Some(crate::arrow_stream::frame_stream(frame))),
        }
    }
}

#[pymethods]
impl ArrowFrame {
    /// The stream in a capsule; the frame's own types, whatever schema is requested.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, pyo3::types::PyCapsule>> {
        let _ = requested_schema;
        let stream = self
            .stream
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .ok_or_else(|| pyo3::exceptions::PyValueError::new_err("The frame was read already"))?;
        pyo3::types::PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

/// The result of a query, read through binary COPY.
#[cfg(feature = "postgres")]
#[pyfunction]
fn pg_query(py: Python<'_>, settings: String, sql: String) -> PyResult<ArrowFrame> {
    py.detach(|| crate::postgres::query(&settings, &sql).map(ArrowFrame::new))
        .map_err(to_python)
}

/// Writes an Arrow IPC stream into a table through binary COPY; returns the rows written.
#[cfg(feature = "postgres")]
#[pyfunction]
fn pg_write(
    py: Python<'_>,
    settings: String,
    data: &[u8],
    table: String,
    policy: String,
) -> PyResult<u64> {
    py.detach(|| crate::postgres::write(&settings, data, &table, &policy))
        .map_err(to_python)
}

/// A PostgreSQL connection for queries through binary COPY; queries release the GIL.
#[cfg(feature = "postgres")]
#[pyclass(frozen)]
struct PgConnection {
    connection: std::sync::Mutex<crate::postgres::Connection>,
}

#[cfg(feature = "postgres")]
#[pymethods]
impl PgConnection {
    #[new]
    fn new(py: Python<'_>, settings: String) -> PyResult<Self> {
        let connection = py
            .detach(|| crate::postgres::Connection::open(&settings))
            .map_err(to_python)?;
        Ok(PgConnection {
            connection: std::sync::Mutex::new(connection),
        })
    }

    /// The result of a query, as an Arrow C stream.
    fn query(&self, py: Python<'_>, sql: String) -> PyResult<ArrowFrame> {
        py.detach(|| {
            self.connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .query(&sql)
                .map(ArrowFrame::new)
        })
        .map_err(to_python)
    }
}

/// A MySQL connection for queries in the Python client's types; queries release the GIL.
#[cfg(feature = "mysql")]
#[pyclass(frozen)]
struct MySqlConnection {
    connection: std::sync::Mutex<crate::mysql::Connection>,
}

#[cfg(feature = "mysql")]
#[pymethods]
impl MySqlConnection {
    #[new]
    fn new(py: Python<'_>, settings: String) -> PyResult<Self> {
        let connection = py
            .detach(|| crate::mysql::Connection::open(&settings))
            .map_err(to_python)?;
        Ok(MySqlConnection {
            connection: std::sync::Mutex::new(connection),
        })
    }

    /// The result of a query as an Arrow C stream, and its DECIMAL columns past 38 digits
    /// as JSON (`[[name, precision, scale], ...]`), held as their text.
    fn query(&self, py: Python<'_>, sql: String) -> PyResult<(ArrowFrame, String)> {
        py.detach(|| {
            self.connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .query(&sql)
                .map(|(frame, wide)| (ArrowFrame::new(frame), wide))
        })
        .map_err(to_python)
    }

    /// The result of a query as an Arrow C stream in pandas `read_sql`'s columns, with
    /// TIMESTAMP values in `time_zone`, and its SET columns as JSON (`[name, ...]`).
    fn query_pandas(
        &self,
        py: Python<'_>,
        sql: String,
        time_zone: String,
    ) -> PyResult<(ArrowFrame, String)> {
        py.detach(|| {
            self.connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .query_pandas(&sql, &time_zone)
                .map(|(frame, sets)| (ArrowFrame::new(frame), sets))
        })
        .map_err(to_python)
    }
}

/// A SQL Server connection for queries in typed columns; queries release the GIL.
#[cfg(feature = "mssql")]
#[pyclass(frozen)]
struct MsSqlConnection {
    connection: std::sync::Mutex<crate::mssql::Connection>,
}

#[cfg(feature = "mssql")]
#[pymethods]
impl MsSqlConnection {
    #[new]
    fn new(py: Python<'_>, settings: String) -> PyResult<Self> {
        let connection = py
            .detach(|| crate::mssql::Connection::open(&settings))
            .map_err(to_python)?;
        Ok(MsSqlConnection {
            connection: std::sync::Mutex::new(connection),
        })
    }

    /// The result of a query, as an Arrow C stream.
    fn query(&self, py: Python<'_>, sql: String) -> PyResult<ArrowFrame> {
        py.detach(|| {
            self.connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .query(&sql)
                .map(ArrowFrame::new)
        })
        .map_err(to_python)
    }

    /// Runs the statements, then writes an Arrow IPC stream's rows into `table` by bulk load,
    /// in one transaction; the rows written.
    fn write(
        &self,
        py: Python<'_>,
        data: &[u8],
        table: String,
        statements: Vec<String>,
    ) -> PyResult<u64> {
        py.detach(|| {
            self.connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .write(data, &table, &statements)
        })
        .map_err(to_python)
    }
}

/// `charts.build_time_series_data` on a frame given as an Arrow IPC stream: the charts as
/// JSON (`[[feature, chart], ...]`), or None when the datetime column has at most one value.
/// `features` is JSON: `[[column, "number" | "category"], ...]`.
#[pyfunction]
fn analysis_time_series(
    py: Python<'_>,
    data: &[u8],
    datetime_column: String,
    features: String,
) -> PyResult<Option<String>> {
    use polars::prelude::SerReader;
    let features: Vec<(String, String)> = serde_json::from_str(&features)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    let frame = polars::prelude::IpcStreamReader::new(std::io::Cursor::new(data))
        .finish()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    py.detach(|| crate::cleaner::time_series(&frame, &datetime_column, &features))
        .map_err(to_python)
}

/// The TEXT statistics of `StatisticsCalculator` for the first column (text, no nulls) of an
/// Arrow IPC stream, as JSON; None when Python has to compute them.
#[pyfunction]
fn analysis_text_statistics(py: Python<'_>, data: &[u8]) -> PyResult<Option<String>> {
    use polars::prelude::SerReader;
    let frame = polars::prelude::IpcStreamReader::new(std::io::Cursor::new(data))
        .finish()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    py.detach(|| {
        let column = frame
            .columns()
            .first()
            .ok_or_else(|| crate::error::AtlasError::Invalid("no column".into()))?;
        let text = column
            .str()
            .map_err(|e| crate::error::AtlasError::Invalid(e.to_string()))?;
        if text.null_count() > 0 {
            return Err(crate::error::AtlasError::Invalid("null values".into()));
        }
        let values: Vec<&str> = text.iter().flatten().collect();
        crate::cleaner::text_statistics(&values)
    })
    .map_err(to_python)
}

/// `infer_object_type` for the first column (text) of an Arrow IPC stream: the column
/// type's value, or None when Python decides. `patterns` is JSON: the type patterns.
#[pyfunction]
fn analysis_infer_text_type(
    py: Python<'_>,
    data: &[u8],
    column_name: String,
    category_threshold: usize,
    patterns: String,
) -> PyResult<Option<&'static str>> {
    use polars::prelude::SerReader;
    let patterns: crate::cleaner::TypePatterns = serde_json::from_str(&patterns)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    let frame = polars::prelude::IpcStreamReader::new(std::io::Cursor::new(data))
        .finish()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    py.detach(|| {
        let column = frame
            .columns()
            .first()
            .ok_or_else(|| crate::error::AtlasError::Invalid("no column".into()))?;
        let text = column
            .str()
            .map_err(|e| crate::error::AtlasError::Invalid(e.to_string()))?;
        let values: Vec<Option<&str>> = text.iter().collect();
        crate::cleaner::infer_text_type(&values, &column_name, category_threshold, &patterns)
    })
    .map_err(to_python)
}

/// `StandardizeCapitalizationSubRule.evaluate` for the first column (text, no nulls) of an
/// Arrow IPC stream: "uppercase", "lowercase", or None for no suggestion.
#[pyfunction]
fn analysis_capitalization(
    py: Python<'_>,
    data: &[u8],
    unfiltered_length: usize,
) -> PyResult<Option<&'static str>> {
    use polars::prelude::SerReader;
    let frame = polars::prelude::IpcStreamReader::new(std::io::Cursor::new(data))
        .finish()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    py.detach(|| {
        let column = frame
            .columns()
            .first()
            .ok_or_else(|| crate::error::AtlasError::Invalid("no column".into()))?;
        let text = column
            .str()
            .map_err(|e| crate::error::AtlasError::Invalid(e.to_string()))?;
        if text.null_count() > 0 {
            return Err(crate::error::AtlasError::Invalid("null values".into()));
        }
        let values: Vec<&str> = text.iter().flatten().collect();
        Ok(crate::cleaner::capitalization(&values, unfiltered_length))
    })
    .map_err(to_python)
}

/// `StatisticsCalculator`'s statistics of the first column of an Arrow IPC stream, as JSON
/// `[[name, value], ...]`; None when Python has to compute them. `pattern`: the type's
/// pattern for email, phone number and zip code columns, matched by Python's `re` when
/// `python_flavor`, else as pyarrow's RE2.
#[pyfunction]
fn analysis_column_statistics(
    py: Python<'_>,
    data: &[u8],
    column_type: String,
    null_key: String,
    mode_skips_null: bool,
    pattern: Option<String>,
    python_flavor: bool,
) -> PyResult<Option<String>> {
    use polars::prelude::SerReader;
    let frame = polars::prelude::IpcStreamReader::new(std::io::Cursor::new(data))
        .finish()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    py.detach(|| {
        let column = frame
            .columns()
            .first()
            .ok_or_else(|| crate::error::AtlasError::Invalid("no column".into()))?;
        crate::column_statistics::column_statistics(
            column.as_materialized_series(),
            &column_type,
            &null_key,
            mode_skips_null,
            pattern.as_deref(),
            python_flavor,
        )
    })
    .map_err(to_python)
}

/// For a frame as an Arrow IPC stream: the column types binary COPY writes and the COPY data.
#[cfg(feature = "postgres")]
#[pyfunction]
fn pg_copy_binary<'py>(
    py: Python<'py>,
    data: &[u8],
) -> PyResult<(Vec<String>, Bound<'py, pyo3::types::PyBytes>)> {
    let (types, bytes) = py
        .detach(|| crate::postgres::copy_binary(data))
        .map_err(to_python)?;
    Ok((types, pyo3::types::PyBytes::new(py, &bytes)))
}

/// A window of a run log's lines over its segments (JSON: text, `first_line`, `total_lines`).
#[pyfunction]
#[pyo3(signature = (paths, end, count))]
fn log_window(
    py: Python<'_>,
    paths: Vec<String>,
    end: Option<u64>,
    count: u64,
) -> PyResult<String> {
    let window = py
        .detach(|| crate::logs::window(&paths, end, count))
        .map_err(to_python)?;
    json(&window)
}

/// Lines of a run log that contain the text, case-insensitive (JSON list of line, text).
#[pyfunction]
fn log_search(
    py: Python<'_>,
    paths: Vec<String>,
    needle: String,
    limit: usize,
) -> PyResult<String> {
    let found = py
        .detach(|| crate::logs::search(&paths, &needle, limit))
        .map_err(to_python)?;
    json(&found)
}

/// Masks a table for a development copy (`mage data sample`): reads `input` (Parquet or
/// Arrow IPC), applies `rules` (JSON, column -> rule) with `key`, writes Parquet to
/// `output`; returns the rows and each column's rule (JSON).
#[pyfunction]
fn mask_table(
    py: Python<'_>,
    input: String,
    output: String,
    rules: String,
    key: String,
) -> PyResult<String> {
    let report = py
        .detach(|| crate::mask::mask(&input, &output, &rules, &key))
        .map_err(to_python)?;
    json(&report)
}

/// Which blocks of a pipeline run together (the planner of mage-service-core, I-18):
/// `{"blocks": [...], "options": {...}}` in, the plan out, both JSON.
#[pyfunction]
fn plan_pipeline(input: String) -> PyResult<String> {
    mage_service_core::plan::plan_json(&input).map_err(pyo3::exceptions::PyValueError::new_err)
}

/// What a Python worker's uv.lock installs on a platform ("linux-x86_64", "linux-aarch64",
/// "macos-arm64") for CPython `python` ("3.12"): JSON {bytes, built}.
#[pyfunction]
fn worker_lock_size(lock: String, platform: String, python: String) -> PyResult<String> {
    use mage_service_core::workers::{Lock, Platform};

    let platform: Platform = serde_json::from_value(serde_json::Value::String(platform))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("platform: {e}")))?;
    let lock =
        Lock::parse(&lock).map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    json(&lock.size(platform, &python))
}

/// What several Python workers' uv.lock files install as one environment on a platform: a
/// package they share at one version counts once. JSON {bytes, built}.
#[pyfunction]
fn worker_locks_size(locks: Vec<String>, platform: String, python: String) -> PyResult<String> {
    use mage_service_core::workers::{combined_size, Lock, Platform};

    let platform: Platform = serde_json::from_value(serde_json::Value::String(platform))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("platform: {e}")))?;
    let locks = locks
        .iter()
        .map(|text| Lock::parse(text))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    json(&combined_size(&locks, platform, &python))
}

/// The packages whose version a combined resolution (`name==version` lines) changes in a
/// worker's uv.lock: JSON list of {package, from, to}.
#[pyfunction]
fn worker_lock_changes(lock: String, resolved: String) -> PyResult<String> {
    use mage_service_core::workers::{changes, Lock};

    let lock =
        Lock::parse(&lock).map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    json(&changes(&lock, &resolved))
}

/// Each package a Python worker's uv.lock installs on a platform, largest first: JSON list of
/// {name, version, bytes, built}.
#[pyfunction]
fn worker_lock_packages(lock: String, platform: String, python: String) -> PyResult<String> {
    use mage_service_core::workers::{Lock, Platform};

    let platform: Platform = serde_json::from_value(serde_json::Value::String(platform))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("platform: {e}")))?;
    let lock =
        Lock::parse(&lock).map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    json(&lock.package_sizes(platform, &python))
}

/// What a new uv.lock changes from an old one: JSON list of {package, from, to}, from or to
/// null for a package added or removed.
#[pyfunction]
fn worker_lock_diff(old: String, new: String) -> PyResult<String> {
    use mage_service_core::workers::{diff, Lock};

    let parse = |text: &str| {
        Lock::parse(text).map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
    };
    json(&diff(&parse(&old)?, &parse(&new)?))
}

#[pymodule]
fn column_atlas_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(convert_text_table, module)?)?;
    module.add_function(wrap_pyfunction!(log_window, module)?)?;
    module.add_function(wrap_pyfunction!(plan_pipeline, module)?)?;
    module.add_function(wrap_pyfunction!(worker_lock_size, module)?)?;
    module.add_function(wrap_pyfunction!(worker_locks_size, module)?)?;
    module.add_function(wrap_pyfunction!(worker_lock_changes, module)?)?;
    module.add_function(wrap_pyfunction!(worker_lock_packages, module)?)?;
    module.add_function(wrap_pyfunction!(worker_lock_diff, module)?)?;
    module.add_function(wrap_pyfunction!(log_search, module)?)?;
    #[cfg(feature = "postgres")]
    {
        module.add_function(wrap_pyfunction!(pg_query, module)?)?;
        module.add_function(wrap_pyfunction!(pg_write, module)?)?;
        module.add_function(wrap_pyfunction!(pg_copy_binary, module)?)?;
        module.add_class::<PgConnection>()?;
    }
    module.add_class::<ArrowFrame>()?;
    #[cfg(feature = "mysql")]
    module.add_class::<MySqlConnection>()?;
    #[cfg(feature = "mssql")]
    module.add_class::<MsSqlConnection>()?;
    module.add_class::<NativeTable>()?;
    module.add_function(wrap_pyfunction!(analysis_time_series, module)?)?;
    module.add_function(wrap_pyfunction!(analysis_text_statistics, module)?)?;
    module.add_function(wrap_pyfunction!(analysis_infer_text_type, module)?)?;
    module.add_function(wrap_pyfunction!(analysis_capitalization, module)?)?;
    module.add_function(wrap_pyfunction!(analysis_column_statistics, module)?)?;
    module.add_function(wrap_pyfunction!(validate_contract, module)?)?;
    module.add_function(wrap_pyfunction!(contract_broken_rows, module)?)?;
    module.add_function(wrap_pyfunction!(infer_contract, module)?)?;
    module.add_function(wrap_pyfunction!(check_contract, module)?)?;
    module.add_function(wrap_pyfunction!(contract_compatibility, module)?)?;
    module.add_function(wrap_pyfunction!(profile_columns, module)?)?;
    module.add_function(wrap_pyfunction!(compare_profiles, module)?)?;
    module.add_function(wrap_pyfunction!(diff_outputs, module)?)?;
    module.add_function(wrap_pyfunction!(merge_monitor_records, module)?)?;
    module.add_function(wrap_pyfunction!(monitor_performance, module)?)?;
    module.add_function(wrap_pyfunction!(mask_table, module)?)?;
    module.add("MAX_ROWS", crate::engine::MAX_ROWS)?;
    module.add("MAX_COLUMNS", crate::engine::MAX_COLUMNS)?;
    module.add("MAX_SUMMARY_COLUMNS", crate::engine::MAX_SUMMARY_COLUMNS)?;
    Ok(())
}
