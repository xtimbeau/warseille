library(arrow)
library(duckdb)
library(tidyverse)
library(conflicted, quietly = TRUE)
library(sf)
library(tidytransit)
library(accessibility)

conflict_prefer("filter", "dplyr", quiet=TRUE)
conflict_prefer("select", "dplyr", quiet=TRUE)
conflict_prefer("collect", "dplyr", quiet=TRUE)
conflict_prefer("between", "dplyr", quiet=TRUE)
conflict_prefer("first", "dplyr", quiet=TRUE)

dst_transit_26 <- "/space_mounts/data/marseille/distances/src/transit_lines_26"

# paramètre duckdb
con <- DBI::dbConnect(duckdb::duckdb())

DBI::dbExecute(con, 'SET temp_directory = "/tmp"')
DBI::dbExecute(con, 'SET max_temp_directory_size = "100GB"')
DBI::dbExecute(con, 'SET memory_limit = "32GB"')
DBI::dbExecute(con, 'SET threads to 4')
DBI::dbExecute(con, 'SET preserve_insertion_order=false')

source("mglobals.r")

c200ze <- qs2::qs_read(c200ze_file) |> arrange(com, idINS)
com_geo21_scot <- c200ze |> filter(scot) |> distinct(com) |> pull(com) |> as.integer()
com_geo21_ze <- c200ze |> filter(emp>0) |> distinct(com) |> pull(com) |> as.integer()

# lecture directe des parquet par duckdb (beaucoup plus rapide que open_dataset() |> to_duckdb())
# toutes les tables sont sur la même connexion `con` pour pouvoir les joindre
transit_data <- tbl(con, sql(glue::glue(
  "SELECT * FROM read_parquet('{dst_transit_26}/*/*.parquet')"))) |>
  filter(COMMUNE %in% com_geo21_scot, DCLT %in% com_geo21_ze) |>
  filter(lines !="")

delta <- tbl(con, sql(
  "SELECT * FROM read_parquet('/space_mounts/data/marseille/delta_iris/*/*.parquet', hive_partitioning = true)")) |>
  mutate(all = bike+walk+transit+car) |>
  select(fromidINS, toidINS, car, bike, transit, walk, all)

dists_car <- tbl(con, sql(glue::glue(
  "SELECT * FROM read_parquet('{dist_dts}/*/car_dgr.parquet')"))) |>
  filter(mode == "car_dgr") |>
  select(fromidINS, toidINS, distance)

# test line 759
# on filtre AVANT les jointures : delta_iris fait 16 Go, la joindre en entier sature la mémoire
# "759:" en début de chaîne ou après un "|" (évite 1759 ou un pourcentage)
la_ligne <- 759L
transit_759 <- transit_data |>
  filter(sql(glue::glue("regexp_matches(lines, '(^|\\|){la_ligne}:')"))) |>
  compute()  # petite table matérialisée dans duckdb

transit_759 <- transit_759 |>
  inner_join(delta, by = c("fromidINS", "toidINS")) |>  # ne garde que les OD présentes dans delta_iris
  left_join(dists_car, by = c("fromidINS", "toidINS")) |>
  mutate(n_transit = transit / distance)

transit_759 |> summarise(n_transit = sum(n_transit, na.rm = TRUE))

# --- Toutes les lignes empruntées (une ligne par OD x ligne de TC) ---
# lines est au format "ligne:perc|ligne:perc|..."
lignes_long <- transit_759 |>
  mutate(trip_id = row_number()) |>
  mutate(lp = sql("unnest(string_split(lines, '|'))")) |>
  mutate(
    line = split_part(lp, ":", 1L),
    perc = sql("TRY_CAST(split_part(lp, ':', 2) AS DOUBLE)")
  ) |>
  select(trip_id, fromidINS, toidINS, n_transit, line, perc)

liste_lignes <- lignes_long |>
  group_by(line) |>
  summarise(
    n_od      = n_distinct(trip_id),
    n_transit = sum(n_transit, na.rm = TRUE),
    perc_moy  = mean(perc, na.rm = TRUE)
  ) |>
  arrange(desc(n_transit)) |>
  collect()

# --- Combinaisons de lignes (par OD) ---
combis <- transit_759 |>
  mutate(
    l_list    = sql("list_transform(string_split(lines, '|'), lambda x: split_part(x, ':', 1))"),
    combi_set = sql("array_to_string(list_sort(list_distinct(l_list)), ' + ')"),
    n_lignes  = sql("len(list_distinct(l_list))")
  )

combis_ensembles <- combis |>
  group_by(combi_set, n_lignes) |>
  summarise(n_od = n(), n_transit = sum(n_transit, na.rm = TRUE)) |>
  arrange(desc(n_transit)) |>
  collect()

# --- Vecteur des lignes uniques présentes dans les combinaisons ---
lignes_uniques <- combis_ensembles$combi_set |>
  strsplit(" + ", fixed = TRUE) |>
  unlist() |>
  unique() |>
  sort()

# ----- les routes réindexées ----- 
gtfs <- read_gtfs("~/files/mamp_gtfs/mamp_gtfs.zip") 

route_map <- accessibility::gtfs_recode_routes(
  src = "~/files/mamp_gtfs",
  dest = "~/warseille/data/mamp_lines/",
  overwrite = TRUE) |> 
  as_tibble()

# ----- positions géographiques des arrêts de chaque ligne -----
# pour chaque stop : la station parente (parent_station) si elle existe, sinon le stop lui-même
stops_pos <- gtfs$stops |>
  mutate(parent_station = na_if(parent_station, "")) |>
  left_join(gtfs$stops |> select(station_id = stop_id, st_lon = stop_lon, st_lat = stop_lat),
            by = c("parent_station" = "station_id")) |>
  transmute(stop_id,
            point_id = coalesce(parent_station, stop_id),
            type     = if_else(is.na(parent_station), "stop", "station"),
            lon      = if_else(is.na(parent_station), stop_lon, st_lon),
            lat      = if_else(is.na(parent_station), stop_lat, st_lat))

# line_id -> route_id -> trips -> stop_times -> stops
positions_lignes <- route_map |>
  mutate(line_id = as.character(line_id)) |>
  filter(line_id %in% lignes_uniques) |>
  select(line_id, route_id) |>
  inner_join(gtfs$trips |> select(route_id, trip_id), by = "route_id") |>
  inner_join(gtfs$stop_times |> select(trip_id, stop_id), by = "trip_id") |>
  distinct(line_id, stop_id) |>
  left_join(stops_pos, by = "stop_id") |>
  distinct(line_id, point_id, type, lon, lat) |>
  st_as_sf(coords = c("lon", "lat"), crs = 4326)

# liste nommée par line_id : un vecteur de points (sfc) par ligne
positions_par_ligne <- split(st_geometry(positions_lignes), positions_lignes$line_id)

# ----- conversion en sidINS (carreaux de 200 m, EPSG:3035) -----
# sidINS3035() attend des coordonnées en EPSG:3035 -> on reprojette d'abord
positions_lignes <- positions_lignes |>
  mutate(sidINS = st_transform(geometry, 3035) |> st_coordinates() |> r3035::sidINS3035())

# liste nommée par line_id : vecteur des sidINS (uniques) desservis par chaque ligne
sidINS_par_ligne <- split(positions_lignes$sidINS, positions_lignes$line_id) |> map(unique)

# ----- station la plus proche du fromidINS et du toidINS, pour chaque OD -----
# table (line, sidINS de station) envoyée dans duckdb pour être jointe aux OD
stations_lignes <- positions_lignes |>
  st_drop_geometry() |>
  distinct(line = line_id, station_sidINS = sidINS)

stations_lignes_db <- copy_to(con, stations_lignes, "stations_lignes",
                              overwrite = TRUE, temporary = TRUE)

# pour chaque OD, parmi ses lignes de TC (ordre inconnu), garde la ligne dont une station
# est la plus proche du carreau `cote` ("fromidINS" ou "toidINS").
# 1) la station la plus proche ne dépend que du couple (carreau, line) : calculée une fois par couple
# 2) puis rattachée à chaque OD, et on garde la ligne de distance minimale
# distance = même formule que r3035::sidINS2dist (sidINS = x * 100000 + y, carreaux de 200 m)
station_proche_od <- function(cote) {
  station_proche <- lignes_long |>
    distinct(idINS = .data[[cote]], line) |>
    inner_join(stations_lignes_db, by = "line") |>
    mutate(
      dist_station = sql("200 * sqrt(
        power((station_sidINS // 100000) - (idINS // 100000), 2) +
        power((station_sidINS % 100000) - (idINS % 100000), 2))")
    ) |>
    slice_min(dist_station, n = 1, with_ties = FALSE, by = c(idINS, line))
  
  lignes_long |>
    mutate(idINS = .data[[cote]]) |>
    left_join(station_proche, by = c("idINS", "line")) |>
    slice_min(dist_station, n = 1, with_ties = FALSE, by = c(fromidINS, toidINS)) |>
    select(fromidINS, toidINS, n_transit, line, perc, station_sidINS, dist_station)
}

# une ligne par OD : ligne / station la plus proche du départ (_from) et de l'arrivée (_to)
# jointure sur (fromidINS, toidINS) et pas sur trip_id, renuméroté à chaque évaluation
od_station <- station_proche_od("fromidINS") |>
  inner_join(station_proche_od("toidINS") |> select(-n_transit),
             by = c("fromidINS", "toidINS"), suffix = c("_from", "_to")) |>
  collect()

station_to_station <- od_station |>
  distinct(station_sidINS_from, station_sidINS_to) |> 
  rename(
    fromidINS = station_sidINS_from,
    toidINS = station_sidINS_to
  )

jour_du_transit <- '~/warseille/data/mamp_lines/' |> choisir_jour_max_trips()
r5_transit <- routing_setup_r5(
  path = '~/warseille/data/mamp_lines/', 
  date=jour_du_transit,
  n_threads = 4,
  extended = TRUE)
plan("multisession", workers = 4)
iter <- iso_itineraries(
  station_to_station,
  r5_transit,
  dir = "iter", 
  future = TRUE)
