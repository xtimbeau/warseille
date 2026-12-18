library(arrow)
library(duckdb)
library(tidyverse)
library(conflicted, quietly = TRUE)
library(sf)
library(tidytransit)
library(accessibility)
library(ofce)
library(ggspatial)
library(stars)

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
transit_data <- duckdb_open(dst_transit_26, con = con) |>
  filter(COMMUNE %in% com_geo21_scot, DCLT %in% com_geo21_ze) |>
  filter(lines !="")

transit_lines_long <- transit_data |>
  filter(lines != "") |>
  select(fromidINS, toidINS, COMMUNE, DCLT, lines) |>
  mutate(line_id = sql("unnest(string_split(lines, '|'))")) |>
  mutate(line_id = as.integer(sql("split_part(line_id, ':', 1)"))) |>
  select(fromidINS, toidINS, COMMUNE, DCLT, line_id) |> 
  duckdb2parquet("/tmp/transit_long", by = "COMMUNE")

transit_lines_long <- duckdb_open("/tmp/transit_long", con)

delta <- duckdb_open(delta_dts, con) |>
  select(fromidINS, toidINS, transit)

dists_car <- tbl(con, sql(glue::glue(
  "SELECT * FROM read_parquet('{dist_dts}/*/car_dgr.parquet')"))) |>
  filter(mode == "car_dgr") |>
  select(fromidINS, toidINS, distance)

transit <- transit_lines_long |>
  inner_join(delta, by = c("fromidINS", "toidINS")) |>  # ne garde que les OD présentes dans delta_iris
  left_join(dists_car, by = c("fromidINS", "toidINS")) |>
  mutate(n_transit = transit / distance) |> 
  summarise(n_transit = sum(n_transit, na.rm = TRUE),
            .by = line_id) |> 
  collect() |> 
  left_join(vroom::vroom("data/mamp_lines/route_map.csv"), join_by(line_id)) |> 
  arrange(desc(n_transit))


library(dplyr)
library(sf)
library(ggplot2)
library(maptiles)

# --- Tracés des 20 premières lignes (GTFS mamp) ---
z <- path.expand("~/files/mamp_gtfs/mamp_gtfs.zip")
shapes <- data.table::fread(cmd = paste("unzip -p", z, "shapes.txt"))
trips  <- data.table::fread(cmd = paste("unzip -p", z, "trips.txt"))

top <- transit |> slice_max(n_transit, n = 50, with_ties = FALSE)

# forme la plus utilisée pour chaque route
sel <- trips |>
  as_tibble() |>
  filter(route_id %in% top$route_id, shape_id != "") |>
  count(route_id, shape_id) |>
  slice_max(n, by = route_id, with_ties = FALSE)

lines_sf <- shapes |>
  as_tibble() |>
  inner_join(sel, by = "shape_id") |>
  arrange(shape_id, shape_pt_sequence) |>
  st_as_sf(coords = c("shape_pt_lon", "shape_pt_lat"), crs = 4326) |>
  group_by(route_id, shape_id) |>
  summarise(do_union = FALSE, .groups = "drop") |>
  st_cast("LINESTRING") |>
  inner_join(top, by = "route_id") |>
  mutate(lab = coalesce(route_short_name, agency_id)) |>
  st_transform(3035)

# --- Fond de carte sur Marseille ---``
bbox <- bd_read("c200ze") |> filter(scot) |> st_bbox()
bbox2 <- bd_read("c200ze") |> filter(com22 %in% c(13001,
                                                  13201, 13202, 13203, 13204, 
                                                  13205, 13206, 13207, 13208,
                                                  13209, 13210, 13211)) |> st_buffer(1000) |>  st_bbox() 

dc <- bd_read("decor_carte")

# --- Libellés : un point par ligne, positions décalées le long du tracé ---
labs <- suppressWarnings(
  lines_sf |> st_crop(bb) |> st_cast("MULTILINESTRING") |> st_cast("LINESTRING")
) |>
  group_by(lab) |>
  slice_max(st_length(geometry), n = 1, with_ties = FALSE) |>
  ungroup() |>
  arrange(lab) |>
  mutate(frac = rep_len(c(.2, .5, .8, .35, .65), n()))

labs <- st_set_geometry(
  labs,
  st_sfc(Map(\(g, f) st_line_sample(st_sfc(g), sample = f)[[1]],
             st_geometry(labs), labs$frac), crs = 3857)
) |>
  st_cast("POINT") |>
  suppressWarnings()

# --- Carte ---
ggplot() +
  dc + 
  scale_fill_identity() +
  geom_sf(data = lines_sf, aes(linewidth = n_transit, color = n_transit),
          alpha = .6, lineend = "round") +
  geom_sf_label(data = labs, aes(label = lab), fill = "white",
                size = 2.5, label.padding = unit(.1, "lines")) +
  scale_colour_gradient(low = "firebrick1", high = "firebrick4") +
  scale_linewidth(
    range = c(.1, 2),
    labels = scales::label_number(scale_cut = scales::cut_short_scale()),
    name = "Flux estimé") +
  coord_sf(
    xlim = bbox2[c("xmin", "xmax")], ylim = bbox2[c("ymin", "ymax")], 
    crs = st_crs(3035), expand = FALSE) +
  theme_void()
