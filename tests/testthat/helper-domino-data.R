skip_if_not_domino_data <- function() {
  have_domino_data <- reticulate::py_module_available("domino_data")
  if (!have_domino_data) {
    testthat::skip("Domino Data library is not available for testing")
  }
}
