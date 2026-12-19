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
