test_that("io_config() names the profile it lacks", {
  old <- state$io_config
  state$io_config <- list(default = list(POSTGRES_HOST = "localhost"))
  withr::defer(state$io_config <- old)

  expect_equal(io_config(), list(POSTGRES_HOST = "localhost"))

  expect_error(io_config("warehouse"), "no profile warehouse")
})

test_that("Postgres settings become RPostgres arguments", {
  config <- list(
    POSTGRES_DBNAME = "db",
    POSTGRES_HOST = "localhost",
    POSTGRES_PORT = 5432L,
    POSTGRES_USER = "user",
    POSTGRES_PASSWORD = "p:a/s@s",
    POSTGRES_SCHEMA = "analytics",
    POSTGRES_CONNECT_TIMEOUT = "",
    MYSQL_HOST = "elsewhere"
  )

  expect_equal(db_arguments("postgres", config), list(
    dbname = "db",
    host = "localhost",
    port = 5432L,
    user = "user",
    password = "p:a/s@s",
    options = "-c search_path=analytics"
  ))
})

test_that("MySQL and DuckDB settings become driver arguments", {
  mysql <- list(MYSQL_DATABASE = "db", MYSQL_HOST = "h", MYSQL_PORT = "3306")
  duckdb <- list(DUCKDB_DATABASE = "file.duckdb", DUCKDB_SCHEMA = "main")

  expect_equal(
    db_arguments("mysql", mysql),
    list(dbname = "db", host = "h", port = 3306L)
  )
  expect_equal(db_arguments("duckdb", duckdb), list(dbdir = "file.duckdb"))
})

test_that("Redshift settings become RPostgres arguments", {
  config <- list(
    REDSHIFT_DBNAME = "dev",
    REDSHIFT_HOST = "cluster.example.com",
    REDSHIFT_PORT = "5439",
    REDSHIFT_TEMP_CRED_USER = "analyst",
    REDSHIFT_TEMP_CRED_PASSWORD = "secret",
    REDSHIFT_SCHEMA = "analytics"
  )

  expect_equal(db_arguments("redshift", config), list(
    dbname = "dev",
    host = "cluster.example.com",
    port = 5439L,
    user = "analyst",
    password = "secret"
  ))
})

test_that("Redshift IAM credentials are named as Python only", {
  config <- list(REDSHIFT_HOST = "h", REDSHIFT_CLUSTER_ID = "cluster")

  expect_error(db_arguments("redshift", config), "Python blocks only")
})

test_that("SSH tunnels are refused", {
  config <- list(POSTGRES_CONNECTION_METHOD = "ssh_tunnel")

  expect_error(
    db_arguments("postgres", config),
    "direct Postgres connections only"
  )
})

test_that("DUCKDB_SETTINGS become SET statements, quoted", {
  statements <- duckdb_settings(list(
    memory_limit = "512MB", threads = 2, preserve_insertion_order = FALSE,
    s3_url_style = "pa'th"
  ))
  expect_equal(statements, c(
    "SET memory_limit = '512MB'", "SET threads = 2",
    "SET preserve_insertion_order = false", "SET s3_url_style = 'pa''th'"
  ))
  expect_equal(duckdb_settings('{"threads": 4}'), "SET threads = 4")
  expect_equal(duckdb_settings(NULL), character())
})

test_that("DUCKDB_SETTINGS refuse credentials and unknown names", {
  expect_error(duckdb_settings(list(s3_secret_access_key = "x")), "credential")
  # Its AccountKey is the storage account's key (L-243).
  expect_error(
    duckdb_settings(list(
      azure_storage_connection_string = "AccountName=a;AccountKey=k"
    )),
    "credential"
  )
  expect_error(
    duckdb_settings(list(`threads; DROP` = 1)),
    "not a DuckDB setting"
  )
})

test_that("db_connect applies DUCKDB_SETTINGS to the DuckDB connection", {
  skip_if_not_installed("duckdb")
  old <- state$io_config
  state$io_config <- list(default = list(
    DUCKDB_DATABASE = ":memory:",
    DUCKDB_SETTINGS = list(threads = 3)
  ))
  withr::defer(state$io_config <- old)
  connection <- db_connect("duckdb")
  on.exit(DBI::dbDisconnect(connection, shutdown = TRUE))
  query <- "SELECT current_setting('threads') AS t"
  threads <- DBI::dbGetQuery(connection, query)$t
  expect_equal(as.integer(threads), 3L)
})

# A configured ClickHouse that does not answer (a CI job without the service).
skip_if_no_clickhouse <- function(host) {
  port <- as.integer(Sys.getenv("MAGE_TEST_CLICKHOUSE_PORT", "8123"))
  reachable <- tryCatch(
    {
      connection <- socketConnection(host, port, timeout = 2, open = "r+")
      close(connection)
      TRUE
    },
    error = function(e) FALSE,
    warning = function(w) FALSE
  )
  testthat::skip_if(!reachable, "ClickHouse does not answer")
}

test_that("ClickHouse settings become ClickHouseHTTP arguments", {
  config <- list(
    CLICKHOUSE_HOST = "ch", CLICKHOUSE_PORT = "8443", CLICKHOUSE_USERNAME = "u",
    CLICKHOUSE_PASSWORD = "p", CLICKHOUSE_DATABASE = "analytics",
    CLICKHOUSE_INTERFACE = "HTTPS"
  )
  expect_equal(
    db_arguments("clickhouse", config),
    list(host = "ch", port = 8443L, user = "u", password = "p",
         dbname = "analytics", https = TRUE)
  )
  expect_equal(
    db_arguments("clickhouse", list(CLICKHOUSE_HOST = "ch")),
    list(host = "ch")
  )
})

test_that("db_connect reads ClickHouse unsigned integers as integers", {
  skip_if_not_installed("ClickHouseHTTP")
  host <- Sys.getenv("MAGE_TEST_CLICKHOUSE_HOST")
  skip_if(!nzchar(host), "ClickHouse is not configured")
  skip_if_no_clickhouse(host)
  state$io_config <- list(default = list(
    CLICKHOUSE_HOST = host,
    CLICKHOUSE_PORT = Sys.getenv("MAGE_TEST_CLICKHOUSE_PORT", "8123"),
    CLICKHOUSE_USERNAME = Sys.getenv("MAGE_TEST_CLICKHOUSE_USER"),
    CLICKHOUSE_PASSWORD = Sys.getenv("MAGE_TEST_CLICKHOUSE_PASSWORD"),
    CLICKHOUSE_DATABASE = "default"
  ))
  withr::defer(state$io_config <- NULL)
  connection <- db_connect("clickhouse")
  withr::defer(DBI::dbDisconnect(connection))
  rows <- DBI::dbGetQuery(
    connection,
    "SELECT toUInt8(5) AS u8, toUInt16(70) AS u16, true AS b"
  )
  expect_identical(rows$u8, 5L)
  expect_identical(rows$u16, 70L)
  expect_identical(rows$b, TRUE)
})

test_that("read_sql reads ClickHouse", {
  skip_if_not_installed("ClickHouseHTTP")
  host <- Sys.getenv("MAGE_TEST_CLICKHOUSE_HOST")
  skip_if(!nzchar(host), "ClickHouse is not configured")
  skip_if_no_clickhouse(host)
  state$io_config <- list(default = list(
    CLICKHOUSE_HOST = host,
    CLICKHOUSE_PORT = Sys.getenv("MAGE_TEST_CLICKHOUSE_PORT", "8123"),
    CLICKHOUSE_USERNAME = Sys.getenv("MAGE_TEST_CLICKHOUSE_USER"),
    CLICKHOUSE_PASSWORD = Sys.getenv("MAGE_TEST_CLICKHOUSE_PASSWORD"),
    CLICKHOUSE_DATABASE = "default"
  ))
  withr::defer(state$io_config <- NULL)
  rows <- read_sql(
    "SELECT number AS n FROM numbers(3)",
    database = "clickhouse"
  )
  expect_identical(as.integer(rows$n), 0:2)
})

# The ClickHouse of the integration tests as the default profile, for the
# calling test, which is skipped when it is not there.
use_test_clickhouse <- function(env = parent.frame()) {
  testthat::skip_if_not_installed("ClickHouseHTTP")
  host <- Sys.getenv("MAGE_TEST_CLICKHOUSE_HOST")
  testthat::skip_if(!nzchar(host), "ClickHouse is not configured")
  skip_if_no_clickhouse(host)
  state$io_config <- list(default = list(
    CLICKHOUSE_HOST = host,
    CLICKHOUSE_PORT = Sys.getenv("MAGE_TEST_CLICKHOUSE_PORT", "8123"),
    CLICKHOUSE_USERNAME = Sys.getenv("MAGE_TEST_CLICKHOUSE_USER"),
    CLICKHOUSE_PASSWORD = Sys.getenv("MAGE_TEST_CLICKHOUSE_PASSWORD"),
    CLICKHOUSE_DATABASE = "default"
  ))
  withr::defer(state$io_config <- NULL, envir = env)
  connection <- db_connect("clickhouse")
  withr::defer(DBI::dbDisconnect(connection), envir = env)
  connection
}

clickhouse_table_name <- function() {
  paste0("mageml_r_", Sys.getpid(), "_", as.integer(stats::runif(1, 0, 1e9)))
}

test_that("write_table creates a ClickHouse MergeTree table with exact types", {
  connection <- use_test_clickhouse()
  table <- clickhouse_table_name()
  withr::defer(DBI::dbExecute(connection, paste("DROP TABLE IF EXISTS", table)))
  at <- as.POSIXct("2026-12-20 10:00:00.123456", tz = "UTC")
  df <- tibble::tibble(
    id = 1:2,
    amount = c(1.5, NA),
    note = c("a", NA),
    day = as.Date(c("1900-01-01", "2026-12-20")),
    at = c(at, at + 1),
    flag = c(TRUE, FALSE),
    tags = list(list(a = 1), list(b = 2))
  )
  expect_equal(write_table(df, table, database = "clickhouse"), 2L)
  engine <- DBI::dbGetQuery(
    connection,
    sprintf("SELECT engine FROM system.tables WHERE name = '%s'", table)
  )
  expect_identical(engine$engine, "MergeTree")
  types <- DBI::dbGetQuery(
    connection,
    sprintf(
      "SELECT name, type FROM system.columns WHERE table = '%s'
       ORDER BY position",
      table
    )
  )
  expect_identical(
    types$type,
    c(
      "Nullable(Int32)", "Nullable(Float64)", "Nullable(String)",
      "Nullable(Date32)", "Nullable(DateTime64(6, 'UTC'))", "Nullable(Bool)",
      "Nullable(String)"
    )
  )
  rows <- DBI::dbGetQuery(
    connection,
    sprintf(
      "SELECT id, amount, note, toString(day) AS day,
              toString(at) AS at, flag, tags
       FROM %s ORDER BY id",
      table
    )
  )
  expect_identical(rows$day, c("1900-01-01", "2026-12-20"))
  expect_identical(
    rows$at,
    c("2026-12-20 10:00:00.123456", "2026-12-20 10:00:01.123456")
  )
  expect_identical(rows$note, c("a", NA))
  expect_identical(rows$tags, c("{\"a\":1}", "{\"b\":2}"))
})

test_that("write_table replaces ClickHouse rows and keeps the table", {
  connection <- use_test_clickhouse()
  table <- clickhouse_table_name()
  withr::defer(DBI::dbExecute(connection, paste("DROP TABLE IF EXISTS", table)))
  DBI::dbExecute(
    connection,
    paste(
      "CREATE TABLE", table,
      "(id UInt32, amount Decimal(18, 2)) ENGINE = MergeTree ORDER BY id"
    )
  )
  DBI::dbExecute(connection, paste("INSERT INTO", table, "VALUES (1, 1.10)"))
  write_table(tibble::tibble(id = 2:3, amount = c(2.5, 3)), table,
              database = "clickhouse")
  rows <- DBI::dbGetQuery(
    connection,
    paste(
      "SELECT id, toString(amount) AS text, toTypeName(amount) AS type",
      "FROM", table, "ORDER BY id"
    )
  )
  expect_identical(as.integer(rows$id), 2:3)
  expect_identical(rows$text, c("2.5", "3"))
  expect_identical(unique(rows$type), "Decimal(18, 2)")
  definition <- DBI::dbGetQuery(
    connection,
    sprintf(
      "SELECT sorting_key FROM system.tables WHERE name = '%s'", table
    )
  )
  expect_identical(definition$sorting_key, "id")

  # A replace that fails leaves the rows and no staging table.
  expect_error(write_table(
    tibble::tibble(id = "not a number", amount = 1),
    table,
    database = "clickhouse"
  ))
  after <- DBI::dbGetQuery(connection, paste("SELECT id FROM", table))
  expect_identical(sort(as.integer(after$id)), 2:3)
  left <- DBI::dbGetQuery(
    connection,
    sprintf(
      "SELECT name FROM system.tables WHERE name LIKE '%s__mage%%'", table
    )
  )
  expect_identical(nrow(left), 0L)

  write_table(tibble::tibble(id = 4L, amount = 4), table,
              database = "clickhouse", if_exists = "append")
  expect_equal(
    as.numeric(
      DBI::dbGetQuery(connection, paste("SELECT count() AS n FROM", table))$n
    ),
    3
  )
  expect_error(
    write_table(tibble::tibble(id = 5L, amount = 5), table,
                database = "clickhouse", if_exists = "fail"),
    "exists"
  )
})

test_that("an NA appended to a ClickHouse table write_table made stays NA", {
  # ClickHouse stores a NULL sent to a column that is not Nullable as 0 or "".
  connection <- use_test_clickhouse()
  table <- clickhouse_table_name()
  withr::defer(DBI::dbExecute(connection, paste("DROP TABLE IF EXISTS", table)))
  write_table(tibble::tibble(id = 1L, n = 5L, s = "a"), table,
              database = "clickhouse")
  write_table(tibble::tibble(id = 2L, n = NA_integer_, s = NA_character_),
              table, database = "clickhouse", if_exists = "append")
  rows <- DBI::dbGetQuery(
    connection,
    paste("SELECT id, n, s FROM", table, "ORDER BY id")
  )
  expect_identical(rows$n, c(5L, NA))
  expect_identical(rows$s, c("a", NA))
})
