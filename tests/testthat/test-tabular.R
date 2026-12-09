fake_client <- function(auth_type = "Basic", error = NULL) {
  fake <- reticulate::py_run_string("
from domino_data.data_sources import DominoError

class Datasource:
    def __init__(self, name, auth_type):
        self.identifier = 'id-of-' + name
        self.auth_type = auth_type

class FakeClient:
    def __init__(self, auth_type, error):
        self.auth_type = auth_type
        self.error = error
        self.received = None

    def get_datasource(self, name):
        return Datasource(name, self.auth_type)

    def write_table(self, datasource_id, table_name, table, if_table_exists='fail', config=None, credential=None):
        if self.error:
            raise DominoError(self.error)
        self.received = {
            'datasource_id': datasource_id,
            'table_name': table_name,
            'table_class': type(table).__module__ + '.' + type(table).__name__,
            'column_names': table.column_names,
            'column_types': [str(t) for t in table.schema.types],
            'columns': [[str(v) for v in column.to_pylist()] for column in table.columns],
            'if_table_exists': if_table_exists,
            'config': config,
            'credential': credential,
        }
        return table.num_rows
")
  fake$FakeClient(auth_type, error)
}

aws_credentials_file <- function() {
  path <- withr::local_tempfile(.local_envir = parent.frame())
  writeLines(c(
    "[dev]",
    "aws_access_key_id = AKID",
    "aws_secret_access_key = SECRET",
    "aws_session_token = TOKEN"
  ), path)
  path
}

test_that("write_dataframe sends the data frame as a pyarrow Table with the datasource's overrides", {
  skip_if_not_domino_data()
  withr::local_envvar(AWS_SHARED_CREDENTIALS_FILE = aws_credentials_file())
  client <- fake_client(auth_type = "AWSIAMRole")
  sales <- data.frame(
    id = c(1L, NA),
    amount = c(12.5, NA),
    store = c("north", NA),
    open = c(TRUE, NA),
    day = as.Date(c("2026-12-09", NA)),
    at = as.POSIXct(c("2026-12-09 10:30:00", NA), tz = "UTC"),
    region = factor(c("east", NA)),
    stringsAsFactors = FALSE
  )

  written <- DominoDataR::write_dataframe(
    client, "warehouse", "analytics.daily_sales", sales,
    if_table_exists = "truncate",
    override = DominoDataR::add_override(profile = "dev")
  )

  expect_identical(written, 2L)
  received <- reticulate::py_to_r(client$received)
  expect_identical(received$datasource_id, "id-of-warehouse")
  expect_identical(received$table_name, "analytics.daily_sales")
  expect_identical(received$if_table_exists, "truncate")
  expect_identical(received$config, list(profile = "dev"))
  expect_identical(received$credential, list(
    profile = "dev",
    accessKeyID = "AKID",
    secretAccessKey = "SECRET",
    sessionToken = "TOKEN"
  ))
  expect_identical(received$table_class, "pyarrow.lib.Table")
  expect_identical(
    received$column_names,
    c("id", "amount", "store", "open", "day", "at", "region")
  )
  expect_identical(received$column_types, c(
    "int32",
    "double",
    "string",
    "bool",
    "date32[day]",
    "timestamp[us, tz=UTC]",
    "dictionary<values=string, indices=int8, ordered=0>"
  ))
  expect_identical(received$columns, list(
    c("1", "None"),
    c("12.5", "None"),
    c("north", "None"),
    c("True", "None"),
    c("2026-12-09", "None"),
    c("2026-12-09 10:30:00+00:00", "None"),
    c("east", "None")
  ))
})

test_that("write_dataframe refuses an unknown if_table_exists, naming the modes", {
  skip_if_not_domino_data()
  client <- fake_client()

  expect_error(
    DominoDataR::write_dataframe(client, "warehouse", "sales", data.frame(x = 1L), if_table_exists = "upsert"),
    "if_table_exists must be one of \"fail\", \"append\", \"replace\", \"truncate\""
  )
  expect_error(
    DominoDataR::write_dataframe(client, "warehouse", "sales", data.frame(x = 1L), if_table_exists = "rep"),
    "if_table_exists must be one of"
  )
  expect_null(client$received)
})

test_that("write_dataframe refuses arguments it does not take, naming the removed ones", {
  skip_if_not_domino_data()
  client <- fake_client()

  expect_error(
    DominoDataR::write_dataframe(client, "warehouse", "sales", data.frame(x = 1L), chunk_size = 5000),
    "unused arguments (chunk_size = 5000). write_dataframe() no longer takes chunk_size,",
    fixed = TRUE
  )
  expect_error(
    DominoDataR::write_dataframe(client, "warehouse", "sales", data.frame(x = 1L), overide = list()),
    "unused arguments (overide = list()).",
    fixed = TRUE
  )
  expect_null(client$received)
})

test_that("write_dataframe raises the client's error as an R error with its message", {
  skip_if_not_domino_data()
  client <- fake_client(error = "Table analytics.daily_sales already exists")

  expect_error(
    DominoDataR::write_dataframe(client, "warehouse", "analytics.daily_sales", data.frame(x = 1L)),
    "Table analytics.daily_sales already exists",
    fixed = TRUE
  )
})
