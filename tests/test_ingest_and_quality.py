"""Unit tests for trace parsing (forward-fill) and quality gate quarantine rules."""

from __future__ import annotations

import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from src.quality_gate import run_quality_gate
from src.stream_ingest import RAW_SCHEMA, parse_trace_json


def test_parse_trace_json_forward_fills_nacp_and_nic():
    payload = {
        "icao": "abc123",
        "t": "A320",
        "timestamp": 1798416000.0,  # 2026-12-28T00:00:00Z
        "trace": [
            [
                10.0,
                51.5,
                -0.1,
                35000,
                450.0,
                90.0,
                0,
                0,
                {"nac_p": 9, "nic": 8, "rc": 186, "version": 2},
                "adsb_icao",
            ],
            [20.0, 51.51, -0.09, 35000, 450.0, 90.0, 0, 0, None, "adsb_icao"],
            [
                30.0,
                51.52,
                -0.08,
                "ground",
                12.0,
                90.0,
                0,
                0,
                {"nac_p": 3, "nic": 2},
                "adsb_icao",
            ],
        ],
    }
    gz_bytes = gzip.compress(json.dumps(payload).encode("utf-8"))
    rows = parse_trace_json(gz_bytes)

    assert len(rows) == 3
    # Point 1: initial state
    assert rows[0]["nac_p"] == 9
    assert rows[0]["nic"] == 8
    assert rows[0]["is_ground"] is False
    # Point 2: state dict is None -> forward-filled
    assert rows[1]["nac_p"] == 9
    assert rows[1]["nic"] == 8
    assert rows[1]["adsb_version"] == 2
    # Point 3: updated nac_p/nic, ground altitude
    assert rows[2]["nac_p"] == 3
    assert rows[2]["nic"] == 2
    assert rows[2]["is_ground"] is True
    assert rows[2]["alt_baro_ft"] is None


def test_quality_gate_quarantines_all_bad_categories(tmp_path: Path):
    date_str = "2026-12-28"
    raw_dir = tmp_path / "raw" / "adsb" / f"dt={date_str}"
    raw_dir.mkdir(parents=True)

    t_valid = datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc)
    t_next_day = datetime(2026, 12, 29, 0, 5, 0, tzinfo=timezone.utc)

    rows = [
        # 1. Valid row
        {
            "icao": "aaa111", "aircraft_type": "B738", "observed_at_utc": t_valid,
            "lat": 52.0, "lon": 13.0, "alt_baro_ft": 32000, "is_ground": False,
            "pos_type": "adsb_icao", "nac_p": 10, "nic": 8, "rc": 186, "adsb_version": 2,
        },
        # 2. Duplicate of aaa111 at t_valid
        {
            "icao": "aaa111", "aircraft_type": "B738", "observed_at_utc": t_valid,
            "lat": 52.0, "lon": 13.0, "alt_baro_ft": 32000, "is_ground": False,
            "pos_type": "adsb_icao", "nac_p": 10, "nic": 8, "rc": 186, "adsb_version": 2,
        },
        # 3. Null island (0.0, 0.0)
        {
            "icao": "bbb222", "aircraft_type": "A320", "observed_at_utc": t_valid,
            "lat": 0.0, "lon": 0.0, "alt_baro_ft": 10000, "is_ground": False,
            "pos_type": "adsb_icao", "nac_p": 9, "nic": 8, "rc": 186, "adsb_version": 2,
        },
        # 4. Out of date window
        {
            "icao": "ccc333", "aircraft_type": "A320", "observed_at_utc": t_next_day,
            "lat": 48.0, "lon": 2.0, "alt_baro_ft": 25000, "is_ground": False,
            "pos_type": "adsb_icao", "nac_p": 9, "nic": 8, "rc": 186, "adsb_version": 2,
        },
        # 5. Invalid NACp (99)
        {
            "icao": "ddd444", "aircraft_type": "A320", "observed_at_utc": t_valid,
            "lat": 48.0, "lon": 2.0, "alt_baro_ft": 25000, "is_ground": False,
            "pos_type": "adsb_icao", "nac_p": 99, "nic": 8, "rc": 186, "adsb_version": 2,
        },
        # 6. Null required field (lat is None)
        {
            "icao": "eee555", "aircraft_type": "A320", "observed_at_utc": t_valid,
            "lat": None, "lon": 2.0, "alt_baro_ft": 25000, "is_ground": False,
            "pos_type": "adsb_icao", "nac_p": 9, "nic": 8, "rc": 186, "adsb_version": 2,
        },
    ]

    pq.write_table(pa.Table.from_pylist(rows, schema=RAW_SCHEMA), raw_dir / "part-00000.parquet")

    summary = run_quality_gate(date_str, data_dir=tmp_path)
    assert summary["total_rows"] == 6
    assert summary["clean_rows"] == 1
    assert summary["quarantined_rows"] == 5
    assert summary["quarantine_breakdown"] == {
        "duplicate_key": 1,
        "invalid_coords": 1,
        "out_of_date_window": 1,
        "invalid_indicators": 1,
        "null_required": 1,
    }
