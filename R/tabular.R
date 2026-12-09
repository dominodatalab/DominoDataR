# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

#' Query a datasource and returns an arrow Table
#'
#' @import arrow
#'
#' @param client As returned by [datasource_client()]
#' @param datasource The name of the datasource to query
#' @param query The query to run against the provided datasource
#' @param override Configuration values to override ([add_override()])
#'
#' @return An [arrow::Table]
#' @export
query <- function(client, datasource, query, override = list()) {
  datasource <- client$get_datasource(datasource)
  credentials <- DominoDataR::add_credentials(datasource$auth_type, override)
  result <- client$execute(
    datasource$identifier,
    query,
    reticulate::dict(override),
    reticulate::dict(credentials)
  )
  result$reader$to_reader()$read_table()
}

#' Write a data frame to a table of a datasource
#'
#' Either every row is written or the table is left exactly as it was.
#'
#' @param client As returned by [datasource_client()]
#' @param datasource The name of the datasource to write to
#' @param table_name The table as written in SQL, with an optional schema and
#'   catalog such as `"analytics.daily_sales"`. Parts in double quotes or
#'   backticks may contain dots and keep their case.
#' @param data_frame The rows to write, as a data frame or anything else
#'   [arrow::as_arrow_table()] accepts
#' @param if_table_exists What to do when the table already exists. A missing
#'   table is created from `data_frame` in every mode.
#'   * `"fail"` refuses the write and leaves the table as it was.
#'   * `"append"` adds the rows, matching columns by name.
#'   * `"replace"` drops the table and recreates it from `data_frame`.
#'   * `"truncate"` keeps the table's definition and replaces its rows.
#' @param ... Not used. Passing anything here is an error.
#' @param override Configuration values to override ([add_override()])
#'
#' @return The number of rows written
#' @export
#' @examples
#' \dontrun{
#' client <- datasource_client()
#' sales <- data.frame(day = Sys.Date(), store = "north", amount = 125.5)
#' write_dataframe(client, "warehouse", "analytics.daily_sales", sales,
#'                 if_table_exists = "append")
#' }
write_dataframe <- function(client, datasource, table_name, data_frame,
                            if_table_exists = "fail", ..., override = list()) {
  unused <- match.call(expand.dots = FALSE)$...
  if (length(unused) > 0) {
    stop(
      "unused arguments ", sub("^pairlist", "", deparse1(unused)), ". ",
      "write_dataframe() no longer takes chunk_size, handle_mixed_types, ",
      "force, auto_optimize_chunks or max_message_size_mb, because the ",
      "Domino data source proxy now sizes batches, maps column types and ",
      "checks the existing table."
    )
  }
  modes <- c("fail", "append", "replace", "truncate")
  if (length(if_table_exists) != 1 || !if_table_exists %in% modes) {
    stop(
      "if_table_exists must be one of ",
      paste0('"', modes, '"', collapse = ", "),
      call. = FALSE
    )
  }
  datasource <- client$get_datasource(datasource)
  credentials <- DominoDataR::add_credentials(datasource$auth_type, override)
  client$write_table(
    datasource_id = datasource$identifier,
    table_name = table_name,
    table = reticulate::r_to_py(arrow::as_arrow_table(data_frame)),
    if_table_exists = if_table_exists,
    config = reticulate::dict(override),
    credential = reticulate::dict(credentials)
  )
}
