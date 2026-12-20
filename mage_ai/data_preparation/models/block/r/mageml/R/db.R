#' Database settings of an io_config.yaml profile
#'
#' Returns the database settings of a profile in the MageML project's
#' `io_config.yaml`, such as `POSTGRES_HOST`, with environment variables and
#' secrets resolved. Mage passes the profiles whose names appear as text in
#' the block's code, and `"default"`; settings other than those of Postgres,
#' MySQL, DuckDB, Redshift and ClickHouse are left out.
#'
#' @param profile The name of the profile.
#' @return A named list of settings.
#' @export
#' @examples
#' \dontrun{
#' io_config("default")$POSTGRES_HOST
#' }
io_config <- function(profile = "default") {
  profiles <- state$io_config
  if (is.null(profiles[[profile]])) {
    stop(
      sprintf(
        paste0(
          "io_config.yaml has no profile %s with database settings. Mage ",
          "passes the profiles whose names appear as text in the block, ",
          "such as db_connect(\"postgres\", profile = \"%s\")."
        ),
        profile,
        profile
      ),
      call. = FALSE
    )
  }
  profiles[[profile]]
}

check_direct <- function(method, database) {
  if (!is.null(method) && !identical(tolower(method), "direct")) {
    stop(
      sprintf("db_connect() supports direct %s connections only.", database),
      call. = FALSE
    )
  }
}

#' The arguments of DBI::dbConnect() for a database
#'
#' @param database `"postgres"`, `"mysql"` or `"duckdb"`.
#' @param config The settings of an io_config.yaml profile.
#' @return A named list without the settings the profile lacks.
#' @noRd
db_arguments <- function(database, config) {
  setting <- function(key) {
    value <- config[[key]]
    if (is.null(value) || identical(value, "")) NULL else value
  }
  arguments <- switch(database,
    postgres = {
      check_direct(setting("POSTGRES_CONNECTION_METHOD"), "Postgres")
      schema <- setting("POSTGRES_SCHEMA")
      list(
        dbname = setting("POSTGRES_DBNAME"),
        host = setting("POSTGRES_HOST"),
        port = setting("POSTGRES_PORT"),
        user = setting("POSTGRES_USER"),
        password = setting("POSTGRES_PASSWORD"),
        connect_timeout = setting("POSTGRES_CONNECT_TIMEOUT"),
        options = if (!is.null(schema)) paste0("-c search_path=", schema)
      )
    },
    mysql = {
      check_direct(setting("MYSQL_CONNECTION_METHOD"), "MySQL")
      port <- setting("MYSQL_PORT")
      list(
        dbname = setting("MYSQL_DATABASE"),
        host = setting("MYSQL_HOST"),
        port = if (!is.null(port)) as.integer(port),
        user = setting("MYSQL_USER"),
        password = setting("MYSQL_PASSWORD")
      )
    },
    duckdb = list(dbdir = setting("DUCKDB_DATABASE")),
    clickhouse = {
      port <- setting("CLICKHOUSE_PORT")
      interface <- setting("CLICKHOUSE_INTERFACE")
      list(
        host = setting("CLICKHOUSE_HOST"),
        port = if (!is.null(port)) as.integer(port),
        user = setting("CLICKHOUSE_USERNAME"),
        password = setting("CLICKHOUSE_PASSWORD"),
        dbname = setting("CLICKHOUSE_DATABASE"),
        https = if (!is.null(interface)) identical(tolower(interface), "https")
      )
    },
    redshift = {
      user <- setting("REDSHIFT_TEMP_CRED_USER")
      if (is.null(user) && !is.null(setting("REDSHIFT_CLUSTER_ID"))) {
        stop(
          "R connects to Redshift with REDSHIFT_TEMP_CRED_USER and ",
          "REDSHIFT_TEMP_CRED_PASSWORD; IAM credentials (REDSHIFT_CLUSTER_ID) ",
          "are read by Python blocks only.",
          call. = FALSE
        )
      }
      port <- setting("REDSHIFT_PORT")
      list(
        dbname = setting("REDSHIFT_DBNAME"),
        host = setting("REDSHIFT_HOST"),
        port = if (!is.null(port)) as.integer(port),
        user = user,
        password = setting("REDSHIFT_TEMP_CRED_PASSWORD")
      )
    }
  )
  arguments[!vapply(arguments, is.null, logical(1))]
}

#' Connect to a database of io_config.yaml
#'
#' Opens a DBI connection with the settings of a profile in the Mage
#' project's `io_config.yaml`. Postgres and Redshift need the RPostgres
#' package, MySQL RMariaDB, DuckDB duckdb and ClickHouse ClickHouseHTTP; add
#' them to the project's R environment with `rv add`. Close the connection
#' with [DBI::dbDisconnect()].
#'
#' ClickHouse connects over its HTTP port (`CLICKHOUSE_PORT`, 8123), with
#' TLS when `CLICKHOUSE_INTERFACE` is `https`, as Python and SQL blocks do,
#' and reads unsigned integers as integers (`convert_uint = FALSE`):
#' ClickHouseHTTP's default read a UInt8 as a logical and a UInt16 as a date.
#'
#' DuckDB allows one writing process per database file. A DuckDB
#' connection waits for another process to close the file, up to
#' `MAGE_DUCKDB_LOCK_TIMEOUT` seconds (300), as Python and Rust blocks do.
#'
#' A Postgres connection uses `POSTGRES_SCHEMA` as its search path, a
#' Redshift connection `REDSHIFT_SCHEMA`, and a DuckDB connection
#' `DUCKDB_SCHEMA` as its schema. Redshift connects with the profile's
#' temporary credentials (`REDSHIFT_TEMP_CRED_USER`,
#' `REDSHIFT_TEMP_CRED_PASSWORD`).
#'
#' @param database `"postgres"`, `"mysql"`, `"duckdb"`, `"redshift"` or
#'   `"clickhouse"`.
#' @param profile The name of the profile in `io_config.yaml`. Write it as
#'   text in the block, so that Mage passes its settings.
#' @param ... Other arguments of [DBI::dbConnect()].
#' @return A DBI connection.
#' @export
#' @examples
#' \dontrun{
#' load_data <- function() {
#'   connection <- mageml::db_connect("postgres", profile = "default")
#'   on.exit(DBI::dbDisconnect(connection))
#'   DBI::dbGetQuery(connection, "SELECT * FROM users")
#' }
#' }
db_connect <- function(database = c("postgres", "mysql", "duckdb", "redshift",
                                    "clickhouse"),
                       profile = "default",
                       ...) {
  database <- match.arg(database)
  drivers <- c(
    postgres = "RPostgres",
    mysql = "RMariaDB",
    duckdb = "duckdb",
    redshift = "RPostgres",
    clickhouse = "ClickHouseHTTP"
  )
  require_packages(c("DBI", drivers[[database]]))
  arguments <- db_arguments(database, io_config(profile))
  if (database == "clickhouse" && !"convert_uint" %in% names(list(...))) {
    # ClickHouseHTTP's default read a UInt8 of 5 as TRUE and a UInt16 of 70 as
    # the date 1970-03-12; FALSE keeps them integers.
    arguments$convert_uint <- FALSE
  }
  driver <- switch(database,
    postgres = RPostgres::Postgres(),
    mysql = RMariaDB::MariaDB(),
    duckdb = duckdb::duckdb(),
    redshift = RPostgres::Redshift(),
    clickhouse = ClickHouseHTTP::ClickHouseHTTP()
  )
  connect <- function() {
    do.call(DBI::dbConnect, c(list(driver), arguments, list(...)))
  }
  connection <- if (database == "duckdb") {
    connect_waiting_for_lock(connect, arguments$dbdir)
  } else {
    connect()
  }
  schema <- io_config(profile)$DUCKDB_SCHEMA
  if (database == "duckdb" && !is.null(schema) && nzchar(schema)) {
    quoted <- DBI::dbQuoteString(connection, schema)
    DBI::dbExecute(connection, paste("SET schema =", quoted))
  }
  if (database == "duckdb") {
    statements <- duckdb_settings(io_config(profile)$DUCKDB_SETTINGS)
    for (statement in statements) {
      DBI::dbExecute(connection, statement)
    }
  }
  # Redshift takes no search path at connection time.
  schema <- io_config(profile)$REDSHIFT_SCHEMA
  if (database == "redshift" && !is.null(schema) && nzchar(schema)) {
    quoted <- DBI::dbQuoteIdentifier(connection, schema)
    DBI::dbExecute(connection, paste("SET search_path TO", quoted))
  }
  connection
}

#' The SET statements for a profile's DUCKDB_SETTINGS
#'
#' DuckDB settings (memory_limit, threads, s3_endpoint, ...) set on every
#' connection, as Python and Rust blocks set them (I-1065). Names are checked
#' and values quoted; settings that hold credentials are refused.
#'
#' @param settings A named list, or its JSON text.
#' @return A character vector of statements.
#' @noRd
duckdb_settings <- function(settings) {
  empty <- is.null(settings) || identical(settings, "") ||
    identical(settings, "None")
  if (empty) {
    return(character())
  }
  if (is.character(settings)) {
    settings <- jsonlite::fromJSON(settings, simplifyVector = FALSE)
  }
  if (!is.list(settings) || is.null(names(settings))) {
    stop("DUCKDB_SETTINGS is a map of DuckDB settings to their values.",
      call. = FALSE
    )
  }
  statements <- character()
  for (name in names(settings)) {
    key <- tolower(trimws(name))
    if (!grepl("^[a-z][a-z0-9_]*$", key)) {
      stop("DUCKDB_SETTINGS: '", name, "' is not a DuckDB setting name.",
        call. = FALSE
      )
    }
    # An Azure connection string carries the account key (L-243).
    secret <- paste0(
      "(secret|password|token|access_key|session|credential",
      "|connection_string)"
    )
    if (grepl(secret, key)) {
      stop("DUCKDB_SETTINGS: ", key, " holds a credential. Set it in an ",
        "environment variable or with CREATE SECRET, not in io_config.yaml.",
        call. = FALSE
      )
    }
    value <- settings[[name]]
    literal <- if (is.logical(value) && length(value) == 1) {
      if (value) "true" else "false"
    } else if (is.numeric(value) && length(value) == 1) {
      format(value, scientific = FALSE, trim = TRUE)
    } else if (is.character(value) && length(value) == 1) {
      paste0("'", gsub("'", "''", value, fixed = TRUE), "'")
    } else {
      stop("DUCKDB_SETTINGS: ", key, " is not a text, number or true/false.",
        call. = FALSE
      )
    }
    statements <- c(statements, paste0("SET ", key, " = ", literal))
  }
  statements
}

# Opens a DuckDB connection, waiting while another process holds the file's
# lock. R blocks failed at once with "Could not set lock on file" where Python
# and Rust blocks waited (I-1063).
connect_waiting_for_lock <- function(connect, database) {
  timeout <- suppressWarnings(
    as.numeric(Sys.getenv("MAGE_DUCKDB_LOCK_TIMEOUT", "300"))
  )
  if (is.na(timeout)) {
    timeout <- 300
  }
  deadline <- Sys.time() + timeout
  delay <- 0.05
  repeat {
    result <- tryCatch(connect(), error = function(error) error)
    if (!inherits(result, "error")) {
      return(result)
    }
    said <- conditionMessage(result)
    if (!grepl("lock", said, ignore.case = TRUE)) {
      stop(result)
    }
    if (Sys.time() >= deadline) {
      stop(
        "The DuckDB database ", database, " is open for writing in another ",
        "process, and MageML waited ", round(timeout), " s for it. DuckDB ",
        "allows one writing process per database file: close the other ",
        "connection (a notebook, another run, a DuckDB shell), or give blocks ",
        "that run at the same time separate databases. ",
        "MAGE_DUCKDB_LOCK_TIMEOUT sets the wait in seconds. DuckDB said: ",
        said,
        call. = FALSE
      )
    }
    Sys.sleep(delay)
    delay <- min(delay * 2, 1)
  }
}
