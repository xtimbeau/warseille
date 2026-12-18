# init ---------------
library(tidyverse)
library(glue)
library(conflicted)
library(rlang)
library(glue)
library(stringr)
library(pins)
library(AzureStor) 

# globals -----------------------------------------------------------------
ville <- "Marseille"
epci.metropole <- "200054807"

# fichiers importants
mdir <- "/space_mounts/data/marseille/"
localdata <- "~/files/localr5/" |> glue()
scripts <- "~/marseille"
mob2019 <- "{mdir}/mob2019/" |> glue()
home <- "~/marseille"
temp_dir <- "/tmp"
r5files_rep <- "{mdir}/distances/src/" |> glue()
newpredict_file <- "annexes/newpredict.r"
enqmobstarter_file <- "enqmob_starter_V2.R"
mod_rep <- "{mdir}/mod" |> glue()
output_rep <- "{mdir}/output/" |> glue()
dir.create(output_rep, showWarnings = FALSE)
dir.create(mod_rep, showWarnings = FALSE)

# distances, probas et tutti quanti
# r5files_rep <- "{mdir}/distances/router" |> glue()
r5_output <- set_names(
  c("bike.parquet", "cardgr.parquet", "transit.parquet", "walk.parquet"),
  c("bike",         "car",          "transit",         "walk"))
dir_dist <- "{mdir}/distances" |> glue()
idINS_file <- "{mdir}/idINS.parquet" |> glue()
# idINS_scol_file <- "{repository_distances_scol}/idINS.parquet" |> glue()
distances_file <- "{dir_dist}/distances.parquet" |> glue()
dist_dts <- "{dir_dist}/src/distances_dataset" |> glue()
proproba_file <- "{dir_dist}/proba_pro.parquet" |> glue()
nonproproba_file <- "{dir_dist}/proba_nonpro.parquet"
kmpro_file <- "{dir_dist}/km_pro.parquet"
kmnonpro_file <- "{dir_dist}/km_nonpro.parquet"
trajets_pro_file <- "{dir_dist}/trajets_pro.parquet" |> glue()
meaps_rep <- "{dir_dist}/meaps" |> glue()
dir.create(meaps_rep, showWarnings = FALSE)
meaps.joined_file <- "{dir_dist}/meaps/meaps_joined.parquet" |> glue()
meaps_file <- "{meaps_rep}/meaps_est.rda" |> glue()
decor_carte_file <- "{mdir}/decor_carte.rda" |> glue()
mobilites_file <- "{mdir}/mobilites.qs2" |> glue()
repository_notc <- "{temp_dir}/notc" |> glue()
dir.create(repository_notc, showWarnings = FALSE)
localr5 <- str_c(localdata, "/r5_base")
localr5car <- str_c(localdata, "/r5car")

amenites_file <- "{dir_dist}/amenites.qs" |> glue()
trg_file <- "{dir_dist}/trg.qs2" |> glue()
drg_file <- "{dir_dist}/drg.qs2" |> glue()
trgc_file <- "{dir_dist}/trgc.qs2" |> glue()
drgc_file <- "{dir_dist}/drgc.qs2" |> glue()
time_dts <- "{dir_dist}/time_dataset" |> glue()
time_matrix <- "{dir_dist}/time_matrix.qs2" |> glue()
rank_matrix <- "{dir_dist}/rank_matrix.qs2" |> glue()
delta_dts <- "{mdir}/delta_iris" |> glue()
# résultats intermédiaires
mobpro_file <- "{mdir}/mobpro.qs2" |> glue()
empetact <- "{mdir}/empetact.qs2" |> glue()
paires_mobpro_dataset <- "{mdir}/paires_mobpro" |> glue()

## informations spécifique sur la ville
elevation <- "{localr5}/elev_aix_marseille.tif" |> glue()
empze_file <- "{mdir}/empze.qs2" |> glue()
c200_file <- "{mdir}/c200_17.qs2" |> glue()
c200ze_file <- "{mdir}/c200ze.qs2" |> glue()
pbf_file <- "lr.pbf"
pbf_rep <- "{mdir}/OSM/" |> glue()
communes_file <- "{mdir}/communes.qs2" |> glue()
communes_ref_file <- "{mdir}/communes_ref.qs2" |> glue()
communes_ar_file <- "{mdir}/communes_ar.qs2" |> glue()
communes_mb99_file <- "{mdir}/communes_mb99.qs2" |> glue()
emp_pred_file <- "{mdir}/emp_pred.qs2" |> glue()

classification_urbaine <- "{localdata}/autres/classification_urbaine.csv" |> glue()
iris_file <- glue("{mdir}/iris.qs2")
com2021_file <- glue("{mdir}/com2021.qs2")
com2017_file <- glue("{mdir}/com2017.qs2")

## enquetes nationales
deploc_file <- "{mob2019}/k_deploc_public.csv" |> glue()
k_individu_file <- "{mob2019}/k_individu_public.csv" |> glue()
tcm_men_file <- "{mob2019}/tcm_men_public.csv" |> glue()
q_men_file <- "{mob2019}/q_menage_public.csv" |> glue()
tcm_ind_kish_file <- "{mob2019}/tcm_ind_kish_public.csv" |> glue()
enqmobpro <- "{mdir}/mobpro2018.csv" |> glue()
#enqmobscol <- "{DVFdata}/sources/MOB/mobscol2018.csv" |> glue()

# c200ze_file <- marseille_board  %>% pin_download(c200ze.qs2) |> glue()

# 100 minutes de trajet en voiture max et
# 35km pour les probas (au delà proba_car=1)
seuil_temps_car <- 120
seuil_distance_proba <- 35000

# source("secrets/azure.R")
progressr::handlers(global=TRUE)
progressr::handlers("cli")

duckdb2parquet <- function(data, output, by = NULL, overwrite = TRUE, options = list()) {
  con <- dbplyr::remote_con(data)
  query <- dbplyr::sql_render(data, con = con)
  
  fmt <- function(x) {
    if (is.logical(x)) toupper(x)
    else if (is.numeric(x)) as.character(x)
    else DBI::dbQuoteString(con, x)
  }
  
  options <- c(list(FORMAT = "parquet"), options)
  names(options) <- toupper(names(options))
  vals <- vapply(options, \(x) as.character(fmt(x)), character(1))
  # FORMAT is a keyword, not a string
  vals["FORMAT"] <- "PARQUET"
  opts <- paste(names(vals), vals)
  
  if (!is.null(by)) {
    cols <- paste(DBI::dbQuoteIdentifier(con, by), collapse = ", ")
    opts <- c(opts, sprintf("PARTITION_BY (%s)", cols))
    if (overwrite) opts <- c(opts, "OVERWRITE_OR_IGNORE true")
  }
  
  sql <- sprintf("COPY (%s) TO %s (%s)",
                 query, DBI::dbQuoteString(con, output), paste(opts, collapse = ", "))
  invisible(DBI::dbExecute(con, sql))
}

duckdb_open <- function(parquet,
                        con = NULL,
                        table = NULL,
                        cols = "*",
                        where = NULL,
                        hive = TRUE,
                        union_by_name = FALSE) {
  if (is.null(con)) {
    con <- DBI::dbConnect(duckdb::duckdb())
    # the connection is only valid while the returned tbl is alive
  }
  if (dir.exists(parquet)) parquet <- file.path(parquet, "**", "*.parquet")
  parquet <- gsub("'", "''", parquet, fixed = TRUE)
  src <- glue::glue(
    "read_parquet('{parquet}', hive_partitioning = {tolower(hive)},
                  union_by_name = {tolower(union_by_name)})"
  )
  where <- if (is.null(where)) "" else paste("WHERE", where)
  query <- glue::glue("SELECT {cols} FROM {src} {where}")
  
  if (is.null(table)) {
    # no view: the query is inlined, nothing to name or drop
    return(dplyr::tbl(con, dplyr::sql(query)))
  }
  DBI::dbExecute(con, glue::glue(
    "CREATE OR REPLACE VIEW {DBI::dbQuoteIdentifier(con, table)} AS {query}"
  ))
  dplyr::tbl(con, table)
}
unique_table_name <- function(con = DBI::dbConnect(duckdb::duckdb())) {
  tables <- duckdb::duckdb_list_arrow(con)
  max <- tables |> 
    purrr::keep(~stringr::str_match(.x, "table_[0-9]+")) |>
    stringr::str_remove("table_") |> 
    as.numeric() 
  if(length(max)>0)
  max <- stringr::str_pad(max(max)+1, width = 3, pad = "0") else
    max <- 1
  return(stringr::str_c("table_", max))
}

parquet2duckdb <- function(con = DBI::dbConnect(duckdb::duckdb()),
                           parquet,
                           table = unique_table_name(con),
                           cols = "*", 
                           lines = "true",
                           hive  = "true") {
  tables <- DBI::dbListTables(con)
  if(table %in% tables)
    DBI::dbExecute(con, glue("DROP VIEW IF EXISTS {table}"))
  DBI::dbExecute(con, glue::glue("
    CREATE VIEW {table} AS
    SELECT {cols}
    FROM read_parquet('{parquet}', hive_partitioning = {hive})
    WHERE {lines}
  "))
  return(table) 
}

clear_arrow <- function(con = arrow:::arrow_duck_connection()) {
  purrr::map(
    duckdb::duckdb_list_arrow(con=con),
    ~duckdb::duckdb_unregister_arrow(con=con,.x))
}
