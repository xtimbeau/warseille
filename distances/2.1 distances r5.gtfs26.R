setwd("~/warseille")
# init ---------------
library(tidyverse)
library(tidytransit)
library(terra)
library(tictoc)
library(accessibility)
library(r3035)
library(glue)
library(conflicted)
library(arrow)
## globals --------------------
source("mglobals.r")
zone <- communes_mb99_file |> qs2::qs_read() |> sf::st_transform(4326) |> sf::st_bbox() 
progressr::handlers(global = TRUE)
progressr::handlers("cli")

conflicts_prefer(dplyr::filter())
conflicts_prefer(dplyr::select())
conflict_prefer('wday', 'lubridate', quiet=TRUE)
arrow::set_cpu_count(16)
data.table::setDTthreads(8)

run <- TRUE
# mobpro
mobpro <- qs2::qs_read(mobpro_file) |> 
  filter(mobpro95) |> 
  group_by(COMMUNE, DCLT, TRANS) |> 
  summarise(emp = sum(NB_in, na.rm=TRUE), .groups = "drop") |> 
  pivot_wider(names_from = TRANS, values_from = emp, values_fill = 0)

COMMUNEs <- mobpro |> distinct(COMMUNE) |> pull()
DCLTs <- mobpro |> distinct(DCLT) |> pull()

idINSes <- qs2::qs_read(c200ze_file) |> 
  st_drop_geometry() |> 
  dplyr::select(com=com, idINS, scot, emp_resident, ind, amenite, ze) |> 
  mutate(
    from = ze & (ind>0) ,
    to = (emp_resident>0) | (amenite != "" & ze) | (ind>0 & ze)) |> 
  filter((from ) | (to ))

origines <- idINSes |> 
  # filter(str_detect(com, "^13201")) |> 
  filter(from) |> 
  mutate(lon = r3035::idINS2lonlat(idINS)$lon,
         lat = r3035::idINS2lonlat(idINS)$lat) |> 
  dplyr::select(lon, lat, idINS, ind) |> 
  st_as_sf(coords = c("lon", "lat"), crs = 4326)

destinations <- idINSes |> 
  # semi_join(mobpro |> distinct(DCLT), by = c("com"="DCLT")) |> 
  filter(to) |> 
  mutate(lon = r3035::idINS2lonlat(idINS)$lon,
         lat = r3035::idINS2lonlat(idINS)$lat) |> 
  dplyr::select(lon, lat, idINS, emp_resident) |> 
  st_as_sf(coords = c("lon", "lat"), crs = 4326)

# ---- CALCUL DE L'ACCESSIBILITE ----
if(run) {
  ## transit --------------
  future::plan("multisession", workers=4)
  
  # Recodage des route_id en entiers uniques (non exporté par le package)
  unlink("~/warseille/data/mamp_lines/")
  
  route_map <- accessibility::gtfs_recode_routes(
    src = "~/files/mamp_gtfs/",
    dest = "~/warseille/data/mamp_lines/",
    overwrite = TRUE)
  
  message(str_c("Nombre de carreaux sur la zone",
                "résidents = {nrow(origines)}",
                "opportunités&emploi = {nrow(destinations)}",
                sep = "\n") |> glue())
  
  # Choix du jour du transit
  jour_du_transit <- '~/warseille/data/mamp_lines/' |> choisir_jour_max_trips()
  message(
    "jour retenu: \n{lubridate::wday(jour_du_transit, label = TRUE, abbr = FALSE)} {jour_du_transit}" |> 
      glue())

  r5_transit <- routing_setup_r5(
    path = '~/warseille/data/mamp_lines/', 
    date=jour_du_transit,
    n_threads = 4,
    extended = TRUE)
  
  iso_transit_dt <- iso_accessibilite(quoi = destinations, 
                                      ou = origines, 
                                      resolution = 200,
                                      tmax = 120, 
                                      chunk = 1e+6,
                                      pdt = 1,
                                      dir = "transit_26", 
                                      routing = r5_transit,
                                      ttm_out = TRUE,
                                      future=TRUE,
                                      schedule = 4L)
  rm(iso_transit_dt)
  gc()
}

transit <- ttm_fromfile("transit_26", contract = TRUE) |> 
  _[, c("npea", "npep", "from_id", "to_id"):= NULL] |> 
  merge(idINSes |> dplyr::select(fromidINS = idINS, COMMUNE = com), by = "fromidINS") 

unlink("{mdir}/distances/src/transit_lines_26" |> glue(), recursive=TRUE, force=TRUE)
dir.create("{mdir}/distances/src/transit_lines_26" |> glue())
coms <- unique(transit$COMMUNE)
walk(coms, ~{
  data <- transit[COMMUNE==.x, ] |> 
    merge(idINSes |> dplyr::select(toidINS = idINS, DCLT = com), by = "toidINS") 
  dir.create("{mdir}/distances/src/transit_lines_26/{.x}" |> glue())
  arrow::write_parquet(
    data, 
    "{mdir}/distances/src/transit_lines_26/{.x}/transit.parquet" |> glue())
}, .progress=TRUE)

# Montecarlo run over a time window of 1 hour --------------------

if(run) {
  ## transit 05 --------------
  future::plan("multisession", workers=2)
  
  # Recodage des route_id en entiers uniques (non exporté par le package)
  unlink("~/warseille/data/mamp_lines/")
  
  route_map <- accessibility::gtfs_recode_routes(
    src = "~/files/mamp_gtfs/",
    dest = "~/warseille/data/mamp_lines/",
    overwrite = TRUE)
  
  message(str_c("Nombre de carreaux sur la zone",
                "résidents = {nrow(origines)}",
                "opportunités&emploi = {nrow(destinations)}",
                sep = "\n") |> glue())
  
  # Choix du jour du transit
  jour_du_transit <- plage('~/warseille/data/mamp_lines/') |> choisir_jour_max_trips()
  message(
    "jour retenu: \n{lubridate::wday(jour_du_transit, label = TRUE, abbr = FALSE)} {jour_du_transit}" |> 
      glue())
  
  r5_transit05 <- routing_setup_r5(
    path = '~/warseille/data/mamp_lines/', 
    date=jour_du_transit,
    percentiles = .05,
    time_window = 60L,
    montecarlo = 1L, 
    n_threads = 4L,
    extended = TRUE)
  
  iso_transit_dt <- iso_accessibilite(quoi = destinations, 
                                      ou = origines, 
                                      resolution = 200,
                                      tmax = 120, 
                                      chunk = 5e+5,
                                      pdt = 1,
                                      dir = "transit05", 
                                      routing = r5_transit05,
                                      ttm_out = TRUE,
                                      future=TRUE, 
                                      schedule = 4L)
  
  rm(iso_transit_dt)
  gc()
}

transit <- ttm_fromfile("transit05", contract = TRUE) |> 
  _[, c("npea", "npep", "from_id", "to_id"):= NULL] |> 
  merge(idINSes |> dplyr::select(fromidINS = idINS, COMMUNE = com), by = "fromidINS") |> 
  merge(idINSes |> dplyr::select(toidINS = idINS, DCLT = com), by = "toidINS") 

unlink("{mdir}/distances/src/transit05_lines_26" |> glue(), recursive=TRUE, force=TRUE)
dir.create("{mdir}/distances/src/transit05_lines_26" |> glue())
coms <- unique(transit$COMMUNE)
walk(coms, ~{
  data <- transit |> dplyr::filter(COMMUNE==.x)
  dir.create("{mdir}/distances/src/transit05_lines_26/{.x}" |> glue())
  arrow::write_parquet(
    data, 
    "{mdir}/distances/src/transit05_lines_26/{.x}/transit.parquet" |> glue())
}, .progress=TRUE)

if(run) {
  ## transit avec les lignes TER découpées en 3 --------------
  future::plan("multisession", workers=4)
  
  route_map <- accessibility::gtfs_recode_routes(
    src = "~/files/mamp_gtfs/",
    dest = "~/warseille/data/mamp_lines/",
    overwrite = TRUE)
  
  # Découpe des lignes TER en 3 parties de longueur voisine (géométrie des arrêts)
  ter_ids <- route_map |> 
    filter(agency_id == "TER", route_type == 2) |> 
    pull(line_id)
  cut_stops <- accessibility::gtfs_cut_stops(
    src = "~/warseille/data/mamp_lines/",
    line_id = ter_ids,
    map = route_map,
    n = 3,
    bbox = zone)
  # les lignes non découpables sont ignorées avec un warning
  message("lignes TER découpées: {length(cut_stops)} / {length(ter_ids)}" |> glue())
  
  route_map_cut <- accessibility::gtfs_split_line(
    src = "~/warseille/data/mamp_lines/",
    dest = "~/warseille/data/mamp_lines_cut/",
    line_id = as.integer(names(cut_stops)),
    cut_stops = unname(cut_stops),
    map = route_map,
    map_file = "~/warseille/data/route_map_cut.csv",
    overwrite = TRUE)
  
  jour_du_transit <- '~/warseille/data/mamp_lines_cut/' |> choisir_jour_max_trips()
  message(
    "jour retenu: \n{lubridate::wday(jour_du_transit, label = TRUE, abbr = FALSE)} {jour_du_transit}" |> 
      glue())
  
  r5_transit_clines <- routing_setup_r5(
    path = '~/warseille/data/mamp_lines_cut/', 
    date=jour_du_transit,
    percentiles = 0.5,
    time_window = 1L,
    montecarlo = 1L, 
    n_threads = 4L,
    extended = TRUE)
  
  iso_transit_dt <- iso_accessibilite(quoi = destinations, 
                                      ou = origines, 
                                      resolution = 200,
                                      tmax = 120, 
                                      chunk = 6e+5,
                                      pdt = 1,
                                      dir = "transit_clines_26", 
                                      routing = r5_transit_clines,
                                      ttm_out = TRUE,
                                      future=TRUE, 
                                      schedule = 4L)
  
  rm(iso_transit_dt)
  gc()
}

transit <- ttm_fromfile("transit_clines_26", contract = TRUE) |> 
  _[, c("npea", "npep", "from_id", "to_id"):= NULL] |> 
  merge(idINSes |> dplyr::select(fromidINS = idINS, COMMUNE = com), by = "fromidINS") 

unlink("{mdir}/distances/src/transit_clines_26" |> glue(), recursive=TRUE, force=TRUE)
dir.create("{mdir}/distances/src/transit_clines_26" |> glue())
coms <- unique(transit$COMMUNE)
walk(coms, ~{
  data <- transit |> 
    dplyr::filter(COMMUNE==.x) |> 
    merge(idINSes |> dplyr::select(toidINS = idINS, DCLT = com), by = "toidINS") 
  
  dir.create("{mdir}/distances/src/transit_clines_26/{.x}" |> glue())
  arrow::write_parquet(
    data, 
    "{mdir}/distances/src/transit_clines_26/{.x}/transit.parquet" |> glue())
  gc()
}, .progress=TRUE)
