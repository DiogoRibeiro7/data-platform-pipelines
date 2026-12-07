# Shared research data access for R through the verified Python platform CLI.
# Requires jsonlite; arrow is needed only for read_research_parquet().

resolve_research_data <- function(contract, cache_root, backend = "offline",
                                  archive_root = NULL,
                                  executable = "data-platform-lab") {
  if (!backend %in% c("offline", "local", "r2")) stop("Unknown research backend")
  if (!file.exists(contract)) stop("Missing exact article data contract")
  if (backend == "local" && is.null(archive_root)) stop("Select a local archive")
  args <- c("research-data", "resolve", "--contract", contract,
            "--cache-root", cache_root, "--backend", backend)
  if (!is.null(archive_root)) args <- c(args, "--archive-root", archive_root)
  output <- tempfile("research-result-")
  errors <- tempfile("research-errors-")
  on.exit(unlink(c(output, errors)), add = TRUE)
  # Do not put credentials in the command. R2 settings remain in the process environment.
  status <- system2(executable, args = shQuote(args), stdout = output, stderr = errors)
  if (!identical(as.integer(status), 0L)) stop("Research dependency resolution failed")
  result <- jsonlite::fromJSON(output, simplifyVector = FALSE)
  expected <- jsonlite::fromJSON(contract, simplifyVector = FALSE)
  if (!identical(result$article_id, expected$article_id) ||
      length(result$datasets) != length(expected$datasets)) stop("Article identity differs")
  for (pin in expected$datasets) {
    entry <- result$datasets[[pin$name]]
    if (is.null(entry) || !identical(entry$dataset_id, pin$dataset_id) ||
        !identical(entry$catalog_sha256, pin$catalog_sha256) ||
        !identical(entry$parquet_sha256, pin$parquet_sha256) ||
        !file.exists(entry$path)) stop("Resolved dependency differs from the selected pin")
  }
  result
}

read_research_parquet <- function(resolved, name) {
  entry <- resolved$datasets[[name]]
  if (is.null(entry)) stop("Unknown article dependency alias")
  if (!requireNamespace("arrow", quietly = TRUE)) stop("Install the R arrow package")
  # Paths and selected columns originate from the verified dependency resolver.
  arrow::read_parquet(entry$path, col_select = unlist(entry$selected_columns))
}
