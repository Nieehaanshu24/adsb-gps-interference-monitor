# ADS-B GPS Interference Detection Platform

An end-to-end local data engineering platform that detects likely GPS navigation quality degradation events from global aircraft ADS-B traces, tracks event lifecycle (**start, spread, end**), scores **confidence**, and separates **area-wide problems** from **single faulty aircraft**.

> **Important:** This platform detects *likely GPS quality degradation* (`NACp` / `NIC` drops). It never claims the physical or geopolitical cause of interference.

---

## Architecture

```text
GitHub Releases: adsblol/globe_history_2026 (.tar.aa + .tar.ab, streamed via HTTP, ODbL)
        │
        ▼  [src/stream_ingest.py] (idempotent, atomic .tmp -> dt=YYYY-MM-DD)
data/raw/adsb/dt=YYYY-MM-DD/*.parquet  (ZSTD Parquet, 7-day retention)
        │
        ▼  [src/quality_gate.py] (DuckDB vectorized validation)
   ┌────┴────────────────────────────────┐
   ▼ (fail)                              ▼ (pass)
data/quarantine/adsb/dt=*/         data/clean/adsb/dt=*/
rejected.parquet (with reason)     clean.parquet
                                         │
                                         ▼  [dbt-duckdb]
                                   staging (view, adsb_icao only)
                                         │
                                         ▼
                                   marts (star schema: dim_*, fct_grid_hour_health, fct_pipeline_health)
                                         │
                                         ▼  [src/event_tracker.py]
                                   fct_interference_events + fct_event_evidence
                                         │
                      ┌──────────────────┴──────────────────┐
                      ▼                                     ▼
         [Streamlit Dashboard]                 [Airflow DAG + GitHub Actions CI]
         Event Map, Evidence, Health           Daily orchestration + pytest + dbt parse
```

---

## Methodology & Thresholds

All thresholds were defined in writing before coding detection logic in [docs/methodology.md](docs/methodology.md):
- **Direct ADS-B only:** Keeps `adsb_icao` and `adsb_icao_nt`; excludes non-comparable sources (`mlat`, `tisb_*`, `adsr_icao`).
- **Degraded observation:** `nac_p <= 6` or `nic <= 6` (forward-filled from `readsb` state-change dicts).
- **Thin coverage = `unknown_coverage`:** `1° × 1°` grid-hours with `< 5` distinct aircraft are labeled `unknown_coverage`, never "safe".
- **Area event:** `>= 5` distinct aircraft, `>= 3` degraded aircraft, and `>= 25%` degraded in a cell-hour; clustered via 8-connected spatial + `±1h` temporal BFS.
- **Single-aircraft fault:** Aircraft degraded across `>= 2` `sufficient`, non-affected cell-hours where surrounding traffic is healthy.

---

## Setup & Running from a Fresh Clone

### 1. Local Python Run
```bash
cp .env.example .env
pip install -r requirements.txt

# 1. Stream 1 day of adsb.lol data to partitioned Parquet
python -m src.stream_ingest --date 2026-12-28

# 2. Run quality gate (clean vs quarantine)
python -m src.quality_gate --date 2026-12-28

# 3. Build DuckDB star schema & run dbt tests
dbt run --project-dir dbt_project --profiles-dir dbt_project
dbt test --project-dir dbt_project --profiles-dir dbt_project

# 4. Cluster events & separate single-aircraft faults
python -m src.event_tracker

# 5. Launch Streamlit dashboard
streamlit run dashboard/app.py
```

### 2. Docker Compose (Airflow + Streamlit)
```bash
cp .env.example .env
docker compose up --build
```
- **Airflow UI:** `http://localhost:8080` (`admin` / `admin`)
- **Streamlit Dashboard:** `http://localhost:8501`

### 3. Tests
```bash
pytest -v
```

---

## Measured Numbers (`2026-12-28` Real Run)

| Metric | Measured Value |
| :--- | :--- |
| Source archive (`v2026.12.28-planes-readsb-prod-0`) | `3,208.2 MB` (`.tar.aa` + `.tar.ab`), streamed without saving tar |
| Trace files processed | `59,097` |
| Raw rows written | `91,385,055` (`1,949.68 MB` Parquet, runtime `876.26 s`) |
| Clean rows | `91,100,239` (`1,671.87 MB` Parquet, quality gate runtime `36 s`) |
| Quarantined rows | `284,816` (`3.33 MB`: `284,780` `duplicate_key`, `36` `invalid_indicators`) |
| Direct `adsb_icao` rows in staging | `61,380,550` (`1,886,939` non-ADSB excluded) |
| Distinct aircraft (`dim_aircraft`) | `50,027` |
| `1° × 1°` grid cells (`dim_grid_cell`) | `7,638` |
| Grid-hour cells (`fct_grid_hour_health`) | `125,304` (`64,784` normal, `1,131` affected, `59,389` `unknown_coverage`) |
| `dbt run` / `dbt test` | `7/7` models in `26.04 s`; `17/17` tests in `2.29 s` |
| Detected `area_event` clusters | `168` (event tracker runtime `31 s`, `11,213` evidence rows) |
| Detected `single_aircraft_fault` records | `5,135` |
| `pytest` unit tests | `6/6` passed in `0.58 s` |

---

## Comparison with Public GPS Jamming Maps (`gpsjam.org`)

- **Alignment:** Our highest-confidence `2026-12-28` area events—**Black Sea** (`42.41, 29.97`, `919` aircraft, `100%` peak degraded), **Baltic Sea / Kaliningrad** (`55.13, 19.99`, `295` aircraft, `100%` peak degraded), **Persian Gulf** (`25.08, 54.97`, `331` aircraft), and **Eastern Turkey / Georgia** (`41.14, 41.82`, `134` aircraft)—match the well-known persistent interference corridors shown on `gpsjam.org`.
- **Differences:** `gpsjam.org` aggregates daily using H3 hexagons and `NIC` thresholds, whereas this platform tracks **hourly** `1° × 1°` cells using **both `NACp` and `NIC`**, clusters them into start/spread/end events, and explicitly separates `single_aircraft_fault`s.

---

## Limitations

1. **Airport surface `NIC=0` noise:** A few busy US airport cells (e.g., Los Angeles `33.38, -118.0`, Chicago `41.5, -87.5`) triggered `area_event` flags (~41%–50% degraded) because some aircraft report `NIC=0` while taxiing (`is_ground = TRUE`). Filtering `is_ground = FALSE` is a straightforward next improvement.
2. **Spatial resolution:** `1° × 1°` cells (~111 km at the equator) are coarser than H3 resolution-4/5 hexagons.
3. **Single-day validation:** End-to-end numbers above are measured on `2026-12-28`; multi-day backfill works via the same `--date` CLI / Airflow DAG.

---

## Attribution

Aircraft ADS-B trace data is sourced from **[adsb.lol](https://adsb.lol)** (`adsblol/globe_history_2026` on GitHub) and used under the **Open Database License (ODbL)**.
