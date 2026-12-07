# Convert legacy .qs files to .qs2 and verify each conversion.
#
# Must be run in an R session where BOTH `qs` and `qs2` are installed
# (e.g. an older R via `rig`, since qs does not build on R >= 4.6).
# Originals are never modified or deleted.
#
# Usage (from the shell, with an older R):
#   Rscript convert_qs_to_qs2.R /space_mounts/data [--dry-run] [--overwrite]

args <- commandArgs(trailingOnly = TRUE)
dry_run   <- "--dry-run" %in% args
overwrite <- "--overwrite" %in% args
root      <- setdiff(args, c("--dry-run", "--overwrite"))
root      <- if (length(root)) root[1] else "/space_mounts/data"

stopifnot(
  # "qs is required" = requireNamespace("qs", quietly = TRUE),
  "qs2 is required" = requireNamespace("qs2", quietly = TRUE),
  "root directory not found" = dir.exists(root)
)

files <- list.files(root, pattern = "\\.aqs$", recursive = TRUE, full.names = TRUE)
message(length(files), " .aqs files found under ", root)

convert_one <- function(f) {
  out <- sub("\\.aqs$", ".qs2", f)
  res <- list(file = f, output = out, status = NA_character_,
              size_in = file.size(f), size_out = NA_real_, note = "")

  if (file.exists(out) && !overwrite) {
    res$status <- "skipped_exists"
    return(res)
  }
  if (dry_run) {
    res$status <- "dry_run"
    return(res)
  }

  tmp <- paste0(out, ".tmp")
  on.exit(unlink(tmp), add = TRUE)

  tryCatch({
    obj <- readRDS(f)
    qs2::qs_save(obj, tmp)
    back <- qs2::qs_read(tmp)

    if (identical(obj, back)) {
      res$status <- "ok"
    } else if (isTRUE(all.equal(obj, back))) {
      res$status <- "ok_all_equal"
      res$note <- "not strictly identical; all.equal TRUE"
    } else {
      res$status <- "mismatch"
      res$note <- "round-trip differs; .qs2 not kept"
    }

    if (res$status %in% c("ok", "ok_all_equal")) {
      file.rename(tmp, out)
      res$size_out <- file.size(out)
    }
  }, error = function(e) {
    res$status <<- "error"
    res$note <<- conditionMessage(e)
  })

  res
}

results <- vector("list", length(files))
for (i in seq_along(files)) {
  results[[i]] <- convert_one(files[i])
  message(sprintf("[%d/%d] %-14s %s", i, length(files), results[[i]]$status, files[i]))
  gc(verbose = FALSE)
}

manifest <- do.call(rbind, lapply(results, as.data.frame))
manifest_file <- file.path(root, sprintf("qs2_conversion_%s.csv", format(Sys.time(), "%Y%m%d_%H%M%S")))
if (!dry_run) write.csv(manifest, manifest_file, row.names = FALSE)

print(table(manifest$status))
if (!dry_run) message("Manifest written to ", manifest_file)
if (any(manifest$status %in% c("error", "mismatch"))) {
  message("Files needing attention:")
  print(manifest[manifest$status %in% c("error", "mismatch"), c("file", "status", "note")])
}
