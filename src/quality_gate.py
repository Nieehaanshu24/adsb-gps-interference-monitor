"""Quality gate for raw ADS-B Parquet: splits clean vs quarantined rows with reasons."""

from __future__ import annotations

import argparse
import json
import logging
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb

from src.config import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("quality_gate")


def run_quality_gate(date_str: str, data_dir: Path | None = None) -> dict[str, Any]:
    """Validate raw Parquet for date_str into clean/ and quarantine/ partitions."""
    settings = get_settings()
    base_dir = data_dir if data_dir is not None else settings.data_dir

    raw_glob = (base_dir / "raw" / "adsb" / f"dt={date_str}" / "*.parquet").as_posix()
    clean_dir = base_dir / "clean" / "adsb" / f"dt={date_str}"
    quarantine_dir = base_dir / "quarantine" / "adsb" / f"dt={date_str}"

    clean_tmp = base_dir / "clean" / "adsb" / f"dt={date_str}.tmp"
    quar_tmp = base_dir / "quarantine" / "adsb" / f"dt={date_str}.tmp"
    for d in (clean_tmp, quar_tmp):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)

    day_start = f"{date_str} 00:00:00+00"
    next_day = (datetime.strptime(date_str, "%Y-%m-%d").date() + timedelta(days=1)).isoformat()
    day_end = f"{next_day} 00:00:00+00"
    now_utc = datetime.now(timezone.utc).isoformat()

    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            f"""
            CREATE TEMP TABLE tagged AS
            WITH ranked AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY icao, observed_at_utc
                        ORDER BY observed_at_utc
                    ) AS rn
                FROM read_parquet('{raw_glob}')
            )
            SELECT
                icao,
                aircraft_type,
                observed_at_utc,
                lat,
                lon,
                alt_baro_ft,
                is_ground,
                pos_type,
                nac_p,
                nic,
                rc,
                adsb_version,
                CASE
                    WHEN icao IS NULL OR observed_at_utc IS NULL OR lat IS NULL OR lon IS NULL OR pos_type IS NULL
                        THEN 'null_required'
                    WHEN lat < {settings.min_lat} OR lat > {settings.max_lat}
                      OR lon < {settings.min_lon} OR lon > {settings.max_lon}
                      OR (lat = 0.0 AND lon = 0.0)
                        THEN 'invalid_coords'
                    WHEN observed_at_utc < TIMESTAMPTZ '{day_start}'
                      OR observed_at_utc >= TIMESTAMPTZ '{day_end}'
                        THEN 'out_of_date_window'
                    WHEN (nac_p IS NOT NULL AND (nac_p < {settings.min_nac_p} OR nac_p > {settings.max_nac_p}))
                      OR (nic IS NOT NULL AND (nic < {settings.min_nic} OR nic > {settings.max_nic}))
                        THEN 'invalid_indicators'
                    WHEN rn > 1
                        THEN 'duplicate_key'
                    ELSE NULL
                END AS quarantine_reason
            FROM ranked
            """
        )

        counts = con.execute(
            """
            SELECT
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE quarantine_reason IS NULL) AS clean_rows,
                COUNT(*) FILTER (WHERE quarantine_reason IS NOT NULL) AS quarantined_rows
            FROM tagged
            """
        ).fetchone()

        reason_rows = con.execute(
            """
            SELECT quarantine_reason, COUNT(*) AS cnt
            FROM tagged
            WHERE quarantine_reason IS NOT NULL
            GROUP BY quarantine_reason
            ORDER BY cnt DESC
            """
        ).fetchall()

        clean_out = (clean_tmp / "clean.parquet").as_posix()
        quar_out = (quar_tmp / "rejected.parquet").as_posix()

        con.execute(
            f"""
            COPY (
                SELECT
                    icao, aircraft_type, observed_at_utc, lat, lon,
                    alt_baro_ft, is_ground, pos_type, nac_p, nic, rc, adsb_version
                FROM tagged
                WHERE quarantine_reason IS NULL
            ) TO '{clean_out}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT
                    *,
                    TIMESTAMPTZ '{now_utc}' AS quarantined_at_utc
                FROM tagged
                WHERE quarantine_reason IS NOT NULL
            ) TO '{quar_out}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
    finally:
        con.close()

    for tmp_d, final_d in ((clean_tmp, clean_dir), (quar_tmp, quarantine_dir)):
        if final_d.exists():
            shutil.rmtree(final_d)
        tmp_d.rename(final_d)

    summary = {
        "date_utc": date_str,
        "total_rows": counts[0],
        "clean_rows": counts[1],
        "quarantined_rows": counts[2],
        "quarantine_breakdown": {r[0]: r[1] for r in reason_rows},
    }
    (clean_dir / "_quality_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Quality gate summary for %s: %s", date_str, summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run quality gate on one day of raw ADS-B Parquet.")
    parser.add_argument("--date", required=True, help="UTC date in YYYY-MM-DD format")
    args = parser.parse_args()
    run_quality_gate(args.date)


if __name__ == "__main__":
    main()
