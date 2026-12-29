"""Cluster affected grid-hours into interference events and separate single-aircraft faults."""

from __future__ import annotations

import argparse
import logging
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.config import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("event_tracker")


@dataclass(frozen=True)
class CellHourNode:
    cell_key: str
    lat_bin: int
    lon_bin: int
    hour_utc: datetime
    distinct_aircraft: int
    degraded_aircraft: int
    pct_degraded: float


def compute_confidence(affected_aircraft: int, peak_pct_degraded: float, total_cell_hours: int) -> tuple[float, str]:
    """Compute weighted confidence score [0.0, 1.0] and level per docs/methodology.md."""
    aircraft_term = min(affected_aircraft / 10.0, 1.0) * 0.4
    ratio_term = min(max(peak_pct_degraded, 0.0), 1.0) * 0.4
    spread_term = min(total_cell_hours / 4.0, 1.0) * 0.2
    score = round(aircraft_term + ratio_term + spread_term, 4)
    if score >= 0.70:
        level = "high"
    elif score >= 0.40:
        level = "medium"
    else:
        level = "low"
    return score, level


def cluster_affected_cell_hours(nodes: list[CellHourNode]) -> list[list[CellHourNode]]:
    """Group adjacent affected cell-hours (8-connected in space, +-1h in time) via BFS."""
    if not nodes:
        return []

    by_coord: dict[tuple[int, int, datetime], CellHourNode] = {
        (n.lat_bin, n.lon_bin, n.hour_utc): n for n in nodes
    }
    visited: set[tuple[int, int, datetime]] = set()
    clusters: list[list[CellHourNode]] = []

    for node in nodes:
        start_key = (node.lat_bin, node.lon_bin, node.hour_utc)
        if start_key in visited:
            continue

        queue: deque[tuple[int, int, datetime]] = deque([start_key])
        visited.add(start_key)
        cluster: list[CellHourNode] = []

        while queue:
            lat_b, lon_b, hr = queue.popleft()
            cluster.append(by_coord[(lat_b, lon_b, hr)])
            for d_lat in (-1, 0, 1):
                for d_lon in (-1, 0, 1):
                    for d_hr in (-1, 0, 1):
                        if d_lat == 0 and d_lon == 0 and d_hr == 0:
                            continue
                        nb = (lat_b + d_lat, lon_b + d_lon, hr + timedelta(hours=d_hr))
                        if nb in by_coord and nb not in visited:
                            visited.add(nb)
                            queue.append(nb)

        clusters.append(cluster)

    return clusters


def build_events(duckdb_path: Path | None = None) -> dict[str, int]:
    """Read mart tables, detect area events & single-aircraft faults, and write event tables."""
    settings = get_settings()
    db_path = duckdb_path if duckdb_path is not None else settings.duckdb_path

    con = duckdb.connect(str(db_path))
    try:
        affected_rows = con.execute(
            """
            SELECT
                cell_key,
                lat_bin,
                lon_bin,
                hour_utc,
                distinct_aircraft,
                degraded_aircraft,
                pct_degraded
            FROM main_marts.fct_grid_hour_health
            WHERE is_affected_cell_hour = TRUE
            ORDER BY hour_utc, lat_bin, lon_bin
            """
        ).fetchall()

        nodes = [
            CellHourNode(
                cell_key=r[0],
                lat_bin=int(r[1]),
                lon_bin=int(r[2]),
                hour_utc=r[3],
                distinct_aircraft=int(r[4]),
                degraded_aircraft=int(r[5]),
                pct_degraded=float(r[6]),
            )
            for r in affected_rows
        ]

        clusters = cluster_affected_cell_hours(nodes)

        # Fetch all degraded aircraft-cell-hour rows once for fast in-memory join
        degraded_ach = con.execute(
            """
            SELECT
                a.icao,
                a.cell_key,
                a.hour_utc,
                a.obs_count,
                a.degraded_obs_count,
                a.min_nac_p,
                a.min_nic,
                g.is_affected_cell_hour,
                g.coverage_status
            FROM main_marts.fct_aircraft_cell_hour a
            JOIN main_marts.fct_grid_hour_health g
              ON a.cell_key = g.cell_key AND a.hour_utc = g.hour_utc
            WHERE a.is_aircraft_degraded = TRUE
            """
        ).df()

        events_records: list[dict[str, Any]] = []
        evidence_records: list[dict[str, Any]] = []

        # 1. Area events
        area_cell_hours: set[tuple[str, datetime]] = set()
        for idx, cluster in enumerate(clusters, start=1):
            start_utc = min(n.hour_utc for n in cluster)
            end_utc = max(n.hour_utc for n in cluster) + timedelta(hours=1)
            duration_hours = int((end_utc - start_utc).total_seconds() // 3600)

            cells_per_hour: dict[datetime, int] = {}
            for n in cluster:
                cells_per_hour[n.hour_utc] = cells_per_hour.get(n.hour_utc, 0) + 1
                area_cell_hours.add((n.cell_key, n.hour_utc))

            peak_cell_count = max(cells_per_hour.values())
            total_cell_hours = len(cluster)
            center_lat = round(sum(n.lat_bin + 0.5 for n in cluster) / len(cluster), 2)
            center_lon = round(sum(n.lon_bin + 0.5 for n in cluster) / len(cluster), 2)
            peak_pct = max(n.pct_degraded for n in cluster)

            cluster_keys = {(n.cell_key, n.hour_utc) for n in cluster}
            if not degraded_ach.empty:
                mask = [
                    (ck, hr) in cluster_keys
                    for ck, hr in zip(degraded_ach["cell_key"], degraded_ach["hour_utc"])
                ]
                ev_df = degraded_ach[mask]
                affected_aircraft = int(ev_df["icao"].nunique())
            else:
                ev_df = pd.DataFrame()
                affected_aircraft = 0

            event_id = f"area_{start_utc.strftime('%Y%m%dT%H')}_{idx:04d}"
            score, level = compute_confidence(affected_aircraft, peak_pct, total_cell_hours)

            events_records.append(
                {
                    "event_id": event_id,
                    "event_classification": "area_event",
                    "start_utc": start_utc,
                    "end_utc": end_utc,
                    "duration_hours": duration_hours,
                    "peak_cell_count": peak_cell_count,
                    "total_cell_hours": total_cell_hours,
                    "center_lat": center_lat,
                    "center_lon": center_lon,
                    "affected_aircraft_count": affected_aircraft,
                    "peak_pct_degraded": round(peak_pct, 4),
                    "confidence_score": score,
                    "confidence_level": level,
                }
            )

            for _, row in ev_df.iterrows():
                evidence_records.append(
                    {
                        "event_id": event_id,
                        "icao": row["icao"],
                        "cell_key": row["cell_key"],
                        "hour_utc": row["hour_utc"],
                        "obs_count": int(row["obs_count"]),
                        "degraded_obs_count": int(row["degraded_obs_count"]),
                        "min_nac_p": int(row["min_nac_p"]) if pd.notna(row["min_nac_p"]) else None,
                        "min_nic": int(row["min_nic"]) if pd.notna(row["min_nic"]) else None,
                    }
                )

        # 2. Single faulty aircraft (degraded in >= 2 sufficient, non-affected cell-hours)
        single_fault_count = 0
        if not degraded_ach.empty:
            non_area_df = degraded_ach[
                (degraded_ach["coverage_status"] == "sufficient")
                & (degraded_ach["is_affected_cell_hour"] == False)  # noqa: E712
            ]
            for icao, grp in non_area_df.groupby("icao"):
                if len(grp) < 2:
                    continue
                single_fault_count += 1
                start_utc = grp["hour_utc"].min()
                end_utc = grp["hour_utc"].max() + timedelta(hours=1)
                duration_hours = int((end_utc - start_utc).total_seconds() // 3600)
                event_id = f"aircraft_{icao}_{start_utc.strftime('%Y%m%dT%H')}"
                # Approximate center from first cell_key
                lat_b, lon_b = (int(x) for x in grp["cell_key"].iloc[0].split("_"))
                events_records.append(
                    {
                        "event_id": event_id,
                        "event_classification": "single_aircraft_fault",
                        "start_utc": start_utc,
                        "end_utc": end_utc,
                        "duration_hours": duration_hours,
                        "peak_cell_count": 1,
                        "total_cell_hours": int(len(grp)),
                        "center_lat": lat_b + 0.5,
                        "center_lon": lon_b + 0.5,
                        "affected_aircraft_count": 1,
                        "peak_pct_degraded": 0.0,
                        "confidence_score": 0.5,
                        "confidence_level": "medium",
                    }
                )

        events_df = pd.DataFrame(
            events_records,
            columns=[
                "event_id", "event_classification", "start_utc", "end_utc",
                "duration_hours", "peak_cell_count", "total_cell_hours",
                "center_lat", "center_lon", "affected_aircraft_count",
                "peak_pct_degraded", "confidence_score", "confidence_level",
            ],
        )
        evidence_df = pd.DataFrame(
            evidence_records,
            columns=[
                "event_id", "icao", "cell_key", "hour_utc",
                "obs_count", "degraded_obs_count", "min_nac_p", "min_nic",
            ],
        )

        con.execute("CREATE SCHEMA IF NOT EXISTS main_marts")
        con.register("events_df_view", events_df)
        con.register("evidence_df_view", evidence_df)
        con.execute("CREATE OR REPLACE TABLE main_marts.fct_interference_events AS SELECT * FROM events_df_view")
        con.execute("CREATE OR REPLACE TABLE main_marts.fct_event_evidence AS SELECT * FROM evidence_df_view")
    finally:
        con.close()

    summary = {
        "area_events": len(clusters),
        "single_aircraft_faults": single_fault_count,
        "evidence_rows": len(evidence_records),
    }
    logger.info("Event tracking complete: %s", summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Cluster affected grid-hours into events.")
    parser.add_argument("--duckdb-path", default=None, help="Optional override path to adsb.duckdb")
    args = parser.parse_args()
    build_events(Path(args.duckdb_path) if args.duckdb_path else None)


if __name__ == "__main__":
    main()
