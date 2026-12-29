# Methodology & Written Threshold Definitions

This document defines every metric, filter, and threshold **before** any detection logic is written.

---

## 1. Data Source & Attribution

- **Source:** `adsb.lol` `globe_history` daily releases on GitHub (`adsblol/globe_history_2026`).
- **Licence:** Open Database License (**ODbL**). All outputs, dashboards, and documentation must attribute `adsb.lol` under ODbL.
- **Scope:** We detect **likely GPS quality degradation events** from ADS-B navigation indicators. We **never** claim the physical or geopolitical cause of interference (e.g., jamming vs. spoofing vs. military activity).

---

## 2. Why `NACp` and `NIC`, and Why Non-Comparable Sources Are Excluded

- **`NACp` (Navigation Accuracy Category for Position, `0–11`):**
  - Reports the 95% horizontal position accuracy bound from the aircraft's onboard navigation system.
  - `NACp >= 8`: `< 0.05 NM` (~92.6 m) — normal GPS accuracy.
  - `NACp <= 6`: `>= 0.3 NM` (~556 m) — degraded accuracy (`NACp = 0` means unknown / `>= 10 NM`).
- **`NIC` (Navigation Integrity Category, `0–11`):**
  - Reports the integrity containment radius (`rc`) around the position.
  - `NIC >= 7`: `< 0.2 NM` — normal integrity.
  - `NIC <= 6`: `>= 0.6 NM` (or `0` = unknown) — degraded integrity.
- **Excluded sources (`mlat`, `tisb_*`, `adsr_icao`, `mode_s`):**
  - `mlat` positions are computed by ground receivers via time-difference-of-arrival, not onboard GPS.
  - `tisb_*` and `adsr_icao` are ground-uplinked or rebroadcast targets without comparable onboard `NACp`/`NIC`.
  - Only `adsb_icao` and `adsb_icao_nt` are included in degradation metrics; excluded rows are counted in `fct_pipeline_health`.

---

## 3. Quality Gate & Quarantine Rules

Before entering `staging`, every row must pass:
1. **Required fields non-null:** `icao`, `observed_at_utc`, `lat`, `lon`, `pos_type`.
2. **Valid coordinates:** `-90.0 <= lat <= 90.0` and `-180.0 <= lon <= 180.0` (excluding exact `(0.0, 0.0)` null-island artifacts).
3. **Valid timestamp:** `observed_at_utc` falls within the target UTC date `[date 00:00:00Z, date 23:59:59Z]` (no future timestamps).
4. **Valid indicator bounds (when present):** `0 <= nac_p <= 11` and `0 <= nic <= 11`.
5. **Deduplication:** Duplicate `(icao, observed_at_utc)` rows are quarantined with reason `duplicate_key`.

Failed rows are written to `data/quarantine/dt=YYYY-MM-DD/rejected.parquet` with `quarantine_reason`.

---

## 4. Grid, Coverage & Degradation Thresholds

- **Spatial unit:** `1° × 1°` latitude/longitude grid cell (`FLOOR(lat)`, `FLOOR(lon)`), aggregated per **UTC hour**.
- **Thin receiver coverage = `unknown_coverage` (never "safe"):**
  - If a cell-hour has `< 5` distinct `adsb_icao` aircraft (`min_aircraft_per_cell_hour = 5`), its status is **`unknown_coverage`**. We never label thin coverage as normal/safe.
- **Degraded observation:**
  - An observation is flagged `is_degraded = TRUE` when `nac_p <= 6` **OR** `nic <= 6` (when both are non-null; if one is null and the other is `<= 6`, still flagged degraded; if both are null, excluded from degradation numerator).
- **Degraded aircraft in a cell-hour:**
  - An aircraft is counted as degraded in a cell-hour if it has `>= 2` degraded observations (or `> 50%` of its observations in that cell-hour degraded) to avoid single-packet glitches.

---

## 5. Separating Area Events from Single-Aircraft Faults

- **Area Problem (`area_event`):**
  - A cell-hour is flagged as an **affected cell-hour** when:
    - `distinct_aircraft >= 5` (sufficient coverage), AND
    - `degraded_aircraft >= 3`, AND
    - `degraded_aircraft / distinct_aircraft >= 0.25` (at least 25% of aircraft in the cell-hour are degraded).
- **Single Faulty Aircraft (`single_aircraft_fault`):**
  - An aircraft has degraded `NACp`/`NIC` across `>= 2` hours or cells while `>= 5` other aircraft in the same cell-hours report normal `NACp >= 8` and `NIC >= 7` (`pct_degraded < 0.25`).

---

## 6. Event Lifecycle (Start, Spread, End) & Confidence Score

- **Clustering:** Adjacent affected cell-hours (8-connected spatial neighbors `|Δlat| <= 1, |Δlon| <= 1` and `|Δhour| <= 1`) are grouped into a single `event_id`.
- **Lifecycle:**
  - `start_utc`: earliest affected `hour_utc` in the cluster.
  - `end_utc`: latest affected `hour_utc` in the cluster (`+ 1 hour`).
  - `peak_cell_count`: maximum number of affected cells in any single hour (measures **spread**).
- **Confidence Score (`0.0 – 1.0`, or `low` / `medium` / `high`):**
  - Weighted score combining:
    1. **Aircraft count** (`min(affected_aircraft / 10, 1.0)` — weight `0.4`)
    2. **Degradation ratio** (`peak_pct_degraded` — weight `0.4`)
    3. **Persistence/Spread** (`min(cell_hours / 4, 1.0)` — weight `0.2`)
  - `high` (`>= 0.70`), `medium` (`0.40 – 0.69`), `low` (`< 0.40`).
