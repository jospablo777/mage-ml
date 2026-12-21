#' Run a query on a database of io_config.yaml
#'
#' Connects with [db_connect()], runs the query and disconnects.
#'
#' @inheritParams db_connect
#' @param query The SQL query.
#' @param params Values for the query's placeholders, such as `$1` in
#'   Postgres or `?` in MySQL and DuckDB, as in [DBI::dbGetQuery()].
#' @return A tibble.
#' @export
#' @examples
#' \dontrun{
#' data_loader(function() {
#'   read_sql(
#'     "SELECT * FROM orders WHERE day = $1",
#'     params = list(as.Date(variable("execution_date")))
#'   )
#' })
#' }
read_sql <- function(query,
                     database = c("postgres", "mysql", "duckdb", "redshift",
                                  "clickhouse"),
                     profile = "default",
                     params = NULL) {
  database <- match.arg(database)
  connection <- db_connect(database, profile = profile)
  on.exit(DBI::dbDisconnect(connection))
  result <- if (is.null(params)) {
    DBI::dbGetQuery(connection, query)
  } else {
    DBI::dbGetQuery(connection, query, params = params)
  }
  tibble::as_tibble(result)
}

#' Format dates as ISO 8601 text
#'
#' R formats the year 1 as `"1"`, which databases read as 2001.
#'
#' @param x A `Date` vector.
#' @return A character vector, with `NA` for `NA`.
#' @noRd
sql_date <- function(x) {
  parts <- as.POSIXlt(x, tz = "UTC")
  text <- sprintf(
    "%04d-%02d-%02d",
    parts$year + 1900L,
    parts$mon + 1L,
    parts$mday
  )
  text[is.na(x)] <- NA_character_
  text
}

#' Format date-times as ISO 8601 text with microseconds
#'
#' RPostgres truncates microseconds, so a date-time held as a double just
#' below its microsecond lost it, and R formats years before 1000 with fewer
#' than four digits. Zoned date-times are written in UTC with their offset.
#'
#' @param x A `POSIXct` vector.
#' @param zone Whether to append the UTC offset.
#' @return A character vector, with `NA` for `NA`.
#' @noRd
sql_datetime <- function(x, zone) {
  micros <- datetime_microseconds(x)
  fraction <- as.integer(micros %% 1000000L)
  seconds <- as.numeric((micros - fraction) %/% 1000000L)
  parts <- as.POSIXlt(seconds, origin = "1970-01-01", tz = "UTC")
  text <- sprintf(
    "%04d-%02d-%02d %02d:%02d:%02d.%06d%s",
    parts$year + 1900L,
    parts$mon + 1L,
    parts$mday,
    parts$hour,
    parts$min,
    as.integer(parts$sec),
    fraction,
    if (zone) "+00:00" else ""
  )
  text[is.na(x)] <- NA_character_
  text
}

#' Prepare a data frame for DBI::dbWriteTable()
#'
#' Dates and date-times become ISO 8601 text with the column types that
#' read it, list columns become JSON text, and Arrow binary columns become
#' blobs.
#'
#' @param df A data frame.
#' @param database `"postgres"`, `"mysql"`, `"duckdb"` or `"redshift"`.
#' @return A list with the data frame and its `field_types`.
#' @noRd
sql_values <- function(df, database) {
  types <- list(
    postgres = c(date = "date", naive = "timestamp", zoned = "timestamptz"),
    mysql = c(date = "DATE", naive = "DATETIME(6)", zoned = "DATETIME(6)"),
    duckdb = c(date = "DATE", naive = "TIMESTAMP", zoned = "TIMESTAMPTZ"),
    redshift = c(date = "date", naive = "timestamp", zoned = "timestamptz")
  )[[database]]
  df <- as.data.frame(df, stringsAsFactors = FALSE, optional = TRUE)
  field_types <- character(0)
  for (column in names(df)) {
    x <- df[[column]]
    if (inherits(x, "Date")) {
      df[[column]] <- sql_date(x)
      field_types[[column]] <- types[["date"]]
    } else if (inherits(x, "POSIXt")) {
      x <- as.POSIXct(x)
      # MySQL's DATETIME has no time zone; zoned date-times are stored in UTC.
      zone <- !is_naive(x) && database != "mysql"
      df[[column]] <- sql_datetime(x, zone)
      field_types[[column]] <- types[[if (is_naive(x)) "naive" else "zoned"]]
    } else if (inherits(x, "arrow_binary")) {
      # as.raw(NULL) is raw(0), which would write an empty value for NULL.
      df[[column]] <- blob::new_blob(
        lapply(x, function(value) if (is.null(value)) NULL else as.raw(value))
      )
    } else if (is.list(x) && !inherits(x, "blob")) {
      df[[column]] <- to_json_text(x)
    }
  }
  list(df = df, field_types = field_types)
}

#' Write a data frame to a table of a database of io_config.yaml
#'
#' Connects with [db_connect()], writes the data frame with
#' [DBI::dbWriteTable()] and disconnects. List columns are written as JSON
#' text. Dates and date-times are written as ISO 8601 text that Mage formats,
#' to keep every microsecond and the years before 1000.
#'
#' ClickHouse has no transactions. Its tables are written through Arrow, and a
#' table `write_table()` creates is a `MergeTree` with exact types: dates as
#' `Date32`, date-times as `DateTime64(6)` with their zone, list columns as
#' JSON text, every column `Nullable` (ClickHouse stores a missing value in a
#' column that is not as 0 or empty text). A replace fills a staging table
#' and swaps it in with `EXCHANGE TABLES`, so readers see the old rows or the
#' new ones, and a write that fails leaves the table as it was.
#'
#' @inheritParams db_connect
#' @param database `"postgres"`, `"mysql"`, `"duckdb"`, `"redshift"` or
#'   `"clickhouse"`.
#' @param df A data frame.
#' @param table The name of the table.
#' @param schema The schema of the table. Defaults to the connection's: the
#'   profile's `POSTGRES_SCHEMA`, `REDSHIFT_SCHEMA` or `DUCKDB_SCHEMA`. For
#'   ClickHouse, the database, by default the profile's `CLICKHOUSE_DATABASE`.
#' @param if_exists What to do when the table exists: `"replace"` its rows,
#'   `"append"` to it or `"fail"`. Replace deletes the rows and inserts the
#'   data frame's in one transaction, keeping the table, its column types,
#'   grants, indexes and the views on it, as Python's export does.
#' @param drop_table With `"replace"`, drop the table and create it again
#'   from the data frame instead (the column types come from the data frame).
#' @return The number of rows written, invisibly.
#' @export
#' @examples
#' \dontrun{
#' #* @data_exporter
#' export_orders <- function(orders, ...) {
#'   write_table(orders, "orders", if_exists = "append")
#' }
#' }
write_table <- function(df,
                        table,
                        database = c("postgres", "mysql", "duckdb", "redshift",
                                     "clickhouse"),
                        profile = "default",
                        schema = NULL,
                        if_exists = c("replace", "append", "fail"),
                        drop_table = FALSE) {
  database <- match.arg(database)
  if_exists <- match.arg(if_exists)
  if (database == "clickhouse") {
    return(write_clickhouse_table(
      df, table, profile, schema, if_exists, drop_table
    ))
  }
  require_packages("blob")
  prepared <- sql_values(df, database)
  connection <- db_connect(database, profile = profile)
  on.exit(DBI::dbDisconnect(connection))
  name <- if (is.null(schema)) {
    DBI::Id(table = table)
  } else {
    DBI::Id(schema = schema, table = table)
  }
  exists <- DBI::dbExistsTable(connection, name)
  if (if_exists == "fail" && exists) {
    stop(sprintf("The table %s exists.", table), call. = FALSE)
  }
  if (if_exists == "replace" && exists && !drop_table) {
    # The table stays: its rows are replaced in one transaction (I-1081). DBI's
    # overwrite dropped it, losing grants, indexes and column types, and a view
    # on it made the drop fail.
    DBI::dbWithTransaction(connection, {
      quoted <- DBI::dbQuoteIdentifier(connection, name)
      DBI::dbExecute(connection, paste("DELETE FROM", quoted))
      DBI::dbWriteTable(connection, name, prepared$df, append = TRUE)
    })
    return(invisible(nrow(prepared$df)))
  }
  append <- if_exists == "append" && exists
  # Column types apply to the tables dbWriteTable() creates.
  field_types <- if (append || length(prepared$field_types) == 0) {
    NULL
  } else {
    prepared$field_types
  }
  DBI::dbWriteTable(
    connection,
    name,
    prepared$df,
    overwrite = if_exists == "replace",
    append = append,
    field.types = field_types
  )
  invisible(nrow(prepared$df))
}

#' ClickHouse types of a data frame's columns
#'
#' The types of the tables [write_table()] creates: date-times keep their
#' microseconds and zone (a naive one is UTC), dates reach before 1970
#' (`Date32`), and every column is `Nullable`, as Python's export makes them:
#' ClickHouse writes a missing value into a column that is not as 0 or empty
#' text, without an error, so a later append with `NA` would change it.
#'
#' @param df A data frame, as `clickhouse_values()` returns it.
#' @return A named character vector.
#' @noRd
clickhouse_types <- function(df) {
  vapply(df, function(x) {
    type <- if (inherits(x, "POSIXt")) {
      zone <- if (is_naive(x)) "UTC" else attr(x, "tzone")[[1]]
      sprintf("DateTime64(6, '%s')", zone)
    } else if (inherits(x, "Date")) {
      "Date32"
    } else if (inherits(x, "integer64")) {
      "Int64"
    } else if (is.logical(x)) {
      "Bool"
    } else if (is.integer(x)) {
      "Int32"
    } else if (is.numeric(x)) {
      "Float64"
    } else {
      "String"
    }
    sprintf("Nullable(%s)", type)
  }, character(1))
}

#' A data frame as ClickHouse reads it through Arrow
#'
#' Factors become text and list columns JSON text; other columns cross as
#' they are, dates and date-times with their microseconds.
#'
#' @param df A data frame.
#' @return A data frame.
#' @noRd
clickhouse_values <- function(df) {
  df <- as.data.frame(df, stringsAsFactors = FALSE, optional = TRUE)
  for (column in names(df)) {
    x <- df[[column]]
    if (is.factor(x)) {
      df[[column]] <- as.character(x)
    } else if (inherits(x, "POSIXt")) {
      df[[column]] <- as.POSIXct(x)
    } else if (is.list(x) && !inherits(x, c("blob", "arrow_binary"))) {
      df[[column]] <- to_json_text(x)
    }
  }
  df
}

#' Write a data frame to a ClickHouse table
#'
#' [write_table()] for ClickHouse: a new table is created from the data
#' frame's types, and a replace goes through a staging table that is swapped
#' in at once (`EXCHANGE TABLES`), as Python's export does.
#'
#' @inheritParams write_table
#' @return The number of rows written, invisibly.
#' @noRd
write_clickhouse_table <- function(df, table, profile, schema, if_exists,
                                   drop_table) {
  df <- clickhouse_values(df)
  connection <- db_connect("clickhouse", profile = profile)
  on.exit(DBI::dbDisconnect(connection))
  database <- if (is.null(schema)) NA else schema
  quoted <- function(name) {
    paste(DBI::dbQuoteIdentifier(connection, c(schema, name)), collapse = ".")
  }
  insert <- function(name) {
    DBI::dbAppendTable(connection, name, df, database = database)
  }
  create <- function(name) {
    types <- clickhouse_types(df)
    columns <- paste(
      DBI::dbQuoteIdentifier(connection, names(types)), types,
      collapse = ", "
    )
    DBI::dbExecute(connection, sprintf(
      "CREATE TABLE %s (%s) ENGINE = MergeTree ORDER BY tuple()",
      quoted(name), columns
    ))
  }
  exists <- nrow(DBI::dbGetQuery(connection, sprintf(
    "SELECT 1 FROM system.tables WHERE database = %s AND name = %s",
    if (is.null(schema)) {
      "currentDatabase()"
    } else {
      DBI::dbQuoteString(connection, schema)
    },
    DBI::dbQuoteString(connection, table)
  ))) > 0
  if (if_exists == "fail" && exists) {
    stop(sprintf("The table %s exists.", table), call. = FALSE)
  }
  if (!exists) {
    create(table)
    insert(table)
    return(invisible(nrow(df)))
  }
  if (if_exists == "append") {
    insert(table)
    return(invisible(nrow(df)))
  }
  # A name of its own per write, without touching the session's random seed.
  staging <- paste0(
    table, "__mage_replace_", Sys.getpid(), "_",
    gsub("[^0-9]", "", format(Sys.time(), "%H%M%OS6"))
  )
  tryCatch(
    {
      if (drop_table) {
        create(staging)
      } else {
        # The table's own columns, engine and sorting key.
        DBI::dbExecute(connection, sprintf(
          "CREATE TABLE %s AS %s", quoted(staging), quoted(table)
        ))
      }
      insert(staging)
      DBI::dbExecute(connection, sprintf(
        "EXCHANGE TABLES %s AND %s", quoted(staging), quoted(table)
      ))
    },
    error = function(error) {
      DBI::dbExecute(connection, paste("DROP TABLE IF EXISTS", quoted(staging)))
      stop(error)
    }
  )
  DBI::dbExecute(connection, paste("DROP TABLE IF EXISTS", quoted(staging)))
  invisible(nrow(df))
}
