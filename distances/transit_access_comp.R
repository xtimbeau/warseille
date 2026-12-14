library(arrow)
library(sf)
library(r3035)
library(data.table)
library(ofce)
library(tidyverse)
library(conflicted)
library(ggspatial)
library(scico)
library(MetricsWeighted)
source("mglobals.r")
conflict_prefer("dt2r", "r3035")
conflict_prefer("r2dt", "r3035")
conflict_prefer("idINS2square", "r3035")
conflict_prefer_all("dplyr", quiet = TRUE)

# Accessibilite en transport en commun, calculee a partir des distances brutes
# (pas de fichier distances.parquet : on lit directement src/<variante>)
# travel_time est en minutes dans les fichiers bruts (voir 3 all_mode.R)

c200ze <- qs2::qs_read(c200ze_file)
seuils <- c(10000, 20000, 50000, 100000, 200000, 300000, 400000, 500000)

# variantes de calcul : ancien (gtfs 2022, r5 ancien) et les 3 recalculs 2026
variantes <- set_names(
  c("transit", "transit_lines", "transit_lines_26")) #, "transit_clines_26"))
variantes_lib <- c(
  transit           = "Transit 2022 (original)",
  transit_lines     = "Transit 2022 (lignes)",
  transit_lines_26  = "Transit 2026 (lignes)",
  transit_clines_26 = "Transit 2026 (lignes coupees)")

emploi <- c200ze |>
  st_drop_geometry() |>
  dplyr::filter(emp > 0) |>
  dplyr::select(toidINS = idINS, emp, ind) |> 
  write_dataset("/tmp/emploi")

emploi <- open_dataset("/tmp/emploi") |>
  to_duckdb()

# somme de l'emploi accessible en t minutes, pour t = 1..120
temps <- 1:120
txt <- str_c("opp", temps, "= sum(opp*as.numeric(travel_time<=",temps, "), na.rm=TRUE)")
unlink("/tmp/access.r")
ff <- file("/tmp/access.r", open = "at")
writeLines("dd <- dd |> summarise(", ff)
walk(head(txt, -1), ~writeLines(str_c(.x, ","), ff))
writeLines(str_c(dplyr::last(txt), ")"), ff)
close(ff)

# controle de la couverture des variantes ------------
# nombre de paires et de destinations atteintes (les variantes 2026 en ont moins)
couverture <- map_dfr(variantes, ~{
  open_dataset(str_c(r5files_rep, .x)) |>
    to_duckdb() |>
    summarise(paires = n(),
              origines = n_distinct(fromidINS),
              destinations = n_distinct(toidINS),
              tt_median = median(travel_time),
              tt_max = max(travel_time)) |>
    collect()
}, .id = "variante")
couverture

# emploi accessible depuis chaque carreau --------------
access <- map_dfr(
  variantes, ~{
    ddo <- open_dataset(str_c(r5files_rep, .x)) |>
      to_duckdb() |>
      # les temps bruts sont en minutes, les seuils en secondes
      dplyr::select(fromidINS, toidINS, travel_time)

    dd <- emploi |>
      left_join(ddo, by = "toidINS") |>
      dplyr::filter(!is.na(fromidINS)) |>
      dplyr::filter(!is.na(travel_time)) |>
      group_by(fromidINS) |>
      rename(opp = emp)

    source("/tmp/access.r", local = TRUE)

    dd |>
      collect() |>
      mutate(mode = .x) |>
      relocate(fromidINS, mode) |>
      mutate(across(-c(fromidINS, mode), ~replace_na(.x, 0)))

  }, .progress = TRUE)

  arrow::write_dataset(access, "/tmp/access_transit")
access <- arrow::open_dataset("/tmp/access_transit") |>
  to_duckdb()

acc_from <- access |>
  dplyr::select(idINS = fromidINS, mode, all_of(str_c("opp", seq(5, 60, 5)))) |>
  collect() |>
  rename_with(~str_replace(.x, "opp", "m"))

bd_write(acc_from)

# temps pour atteindre un seuil d'emplois ---------------
t_access <- imap(variantes, ~{
  res <- access |> dplyr::filter(mode == .x) |> dplyr::select(-mode) |> collect() |>
    rename(idINS = fromidINS)
  res <- accessibility::iso2time(sdt2r(res), seuils = seuils)
  res <- r2sdt(res)
  res[, `:=`(x = NULL, y = NULL, mode = .x)]
  res
}, .progress = TRUE) |>
  bind_rows()

t_access <- t_access |>
  st_drop_geometry() |>
  left_join(c200ze |> dplyr::select(idINS, com, ind), by = "idINS") |>
  mutate(
    geometry = sidINS2square(idINS),
    mode_lib = factor(mode, names(variantes_lib), variantes_lib)) |>
  st_as_sf(crs = 3035)

bd_write(t_access)

# cartes ---------------------
decor_carte <- bd_read("decor_carte")

# temps pour atteindre 50 000 emplois
(access_transit_to50k <- ggplot() +
    decor_carte +
    ofce::theme_ofce_void(axis.text = element_blank()) +
    geom_sf(data = t_access, aes(fill = to50k), col = NA) +
    scico::scale_fill_scico(palette = "hawaii", na.value = NA, direction = -1, name = "mn") +
    annotation_scale(line_width = 0.2, height = unit(0.1, "cm"),
                     text_cex = 0.4, pad_y = unit(0.1, "cm")) +
    facet_wrap(vars(mode_lib)))

# emplois accessibles en 45 minutes
acc45 <- access |>
  dplyr::select(idINS = fromidINS, mode, opp45) |>
  collect() |>
  mutate(geometry = sidINS2square(idINS),
         mode_lib = factor(mode, names(variantes_lib), variantes_lib)) |>
  st_as_sf(crs = 3035)

(access_transit_45mn <- ggplot() +
    decor_carte +
    ofce::theme_ofce_void(axis.text = element_blank()) +
    geom_sf(data = acc45, aes(fill = opp45), col = NA) +
    scico::scale_fill_scico(palette = "hawaii", na.value = NA, direction = 1,
                            name = "emplois", labels = ofce::f2si2) +
    annotation_scale(line_width = 0.2, height = unit(0.1, "cm"),
                     text_cex = 0.4, pad_y = unit(0.1, "cm")) +
    facet_wrap(vars(mode_lib)))

# difference avec l'original, en emplois accessibles en 45 minutes
diff45 <- acc45 |>
  st_drop_geometry() |>
  dplyr::select(idINS, mode, opp45) |>
  pivot_wider(names_from = mode, values_from = opp45) |>
  pivot_longer(-c(idINS, transit), names_to = "mode", values_to = "opp45") |>
  mutate(diff = opp45 - transit,
         rdiff = (opp45 - transit)/transit, 
         geometry = sidINS2square(idINS),
         mode_lib = factor(mode, names(variantes_lib), variantes_lib)) |>
  st_as_sf(crs = 3035)

(access_transit_diff45 <- ggplot() +
    decor_carte +
    ofce::theme_ofce_void(axis.text = element_blank()) +
    geom_sf(data = diff45, aes(fill = rdiff), col = NA) +
    scico::scale_fill_scico(
      palette = "vik", midpoint = 0, na.value = NA,
      name = "emplois",
      limits = c(-0.25, 0.25)) +
    facet_wrap(vars(mode_lib)))

# accessibilite par communes -------------
c_access <- access |>
  collect() |>
  rename(idINS = fromidINS) |>
  left_join(c200ze |> dplyr::select(com, idINS, ind), by = "idINS") |>
  pivot_longer(cols = starts_with("opp"), names_to = "temps", values_to = "opp") |>
  mutate(temps = as.numeric(str_remove(temps, "opp")))

mode_l <- c_access |>
  group_by(com, mode, temps) |>
  summarize(opp = weighted_median(opp, w = ind),
            repr = n(),
            .groups = "drop")

tout <- c_access |>
  group_by(temps, mode) |>
  summarize(opp = weighted_median(opp, w = ind),
            repr = n(),
            .groups = "drop") |>
  mutate(com = "99999")

access_par_com <- bind_rows(mode_l, tout) |>
  ungroup() |>
  mutate(label = case_when(
    com == 13203 ~ 'Marseille 3e',
    com == 13207 ~ 'Marseille 7e',
    com == 13039 ~ 'Fos-sur-Mer',
    com == 13001 ~ 'Aix-en-Provence',
    com == 99999 ~ 'Tout le territoire',
    TRUE ~ str_c("n", com)),
    label = factor(
      label,
      levels =
        c("Tout le territoire",
          "Marseille 3e", "Marseille 7e",
          "Fos-sur-Mer", "Aix-en-Provence")),
    mode_lib = factor(mode, names(variantes_lib), variantes_lib))

bd_write(access_par_com)

(access_par_com_g <- ggplot(access_par_com) +
    geom_line(aes(x = temps, y = opp, group = com), col = "gray80", linewidth = 0.2) +
    geom_line(data = ~filter(.x, !str_detect(label, "^n")),
              aes(x = temps, y = opp, color = label)) +
    scale_x_continuous(breaks = c(0, 20, 40, 60, 80, 100, 120), limits = c(0, 60)) +
    scale_y_log10() +
    ofce::theme_ofce() +
    xlab("temps en minutes") +
    labs(color = "Communes") +
    theme(legend.position = c(0.01, 0.99),
          legend.justification = c(0, 1),
          panel.spacing = unit(12, "pt"),
          plot.margin = margin(l = 6, r = 6),
          panel.grid.major.x = element_line(color = "gray80", linewidth = 0.1)) +
    facet_wrap(vars(mode_lib)))
