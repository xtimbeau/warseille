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

progressr::handlers(global = TRUE)
progressr::handlers("cli")

conflicts_prefer(dplyr::filter())
conflicts_prefer(dplyr::select())
conflict_prefer('wday', 'lubridate', quiet=TRUE)
arrow::set_cpu_count(16)
data.table::setDTthreads(8)

orig <- "{mdir}/distances/src/transit" |> glue()
orig_newr5 <- "{mdir}/distances/src/transit_lines" |> glue()
new_newr5 <- "{mdir}/distances/src/transit_lines_26" |> glue()

tr.orig <- open_dataset(orig) |> 
  to_duckdb() |> 
  group_by(COMMUNE, DCLT) |> 
  summarize(travel_time = mean(travel_time, na.rm=TRUE),
            n = n(),
            .groups = "drop") |> 
  collect() |> 
  arrange(COMMUNE, DCLT)

orig.newr5 <- open_dataset(orig_newr5) |> 
  to_duckdb() |> 
  group_by(COMMUNE, DCLT) |> 
  summarize(travel_time = mean(travel_time, na.rm=TRUE),
            n = n(),
            .groups = "drop") |> 
  collect() |> 
  arrange(COMMUNE, DCLT)

new.newr5 <- open_dataset(new_newr5) |> 
  to_duckdb() |> 
  group_by(COMMUNE, DCLT) |> 
  summarize(travel_time = mean(travel_time, na.rm=TRUE),
            n = n(),
            .groups = "drop") |> 
  collect() |> 
  arrange(COMMUNE, DCLT)

idINSes <- qs2::qs_read(c200ze_file) |> 
  st_drop_geometry() |> 
  dplyr::select(com=com, idINS, scot, emp_resident, ind, amenite, ze) |> 
  mutate(
    from = ze & (ind>0) ,
    to = (emp_resident>0) | (amenite != "" & ze) | (ind>0 & ze)) |> 
  filter((from ) & (ind>0)) |> 
  group_by(com) |> 
  summarize(ind = sum(ind))

data <- tr.orig |> 
  left_join(new.newr5, join_by(COMMUNE, DCLT), suffix = c(".o", ".n")) |> 
  left_join(orig.newr5, join_by(COMMUNE, DCLT), suffix = c("", ".nr5")) |> 
  group_by(COMMUNE) |> 
  mutate(n_dclt = n()) |> 
  ungroup() |> 
  left_join(idINSes, join_by(COMMUNE == com)) |> 
  mutate(ind = ind/n_dclt)

library(patchwork)  

g1 <- ggplot(data) + geom_point(aes(x = travel_time.n, y = travel_time))

g2 <- ggplot(data) + geom_histogram(aes(x = travel_time.o, weights = ind), bins = 100)

g1/g2 + plot_layout(axes = "collect")
