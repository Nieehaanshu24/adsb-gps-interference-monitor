"""Unit tests for Parquet partition retention cleanup."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from src.retention import enforce_retention


def test_enforce_retention_deletes_only_expired_partitions(tmp_path: Path):
    for layer in ("raw", "clean", "quarantine"):
        for d in ("2026-12-20", "2026-12-25", "2026-12-28"):
            (tmp_path / layer / "adsb" / f"dt={d}").mkdir(parents=True)

    removed = enforce_retention(
        retention_days=5,
        reference_date=date(2026, 12, 29),
        data_dir=tmp_path,
        dry_run=False,
    )

    assert len(removed) == 3  # 2026-12-20 across raw, clean, quarantine (< 2026-12-24)
    assert not (tmp_path / "raw" / "adsb" / "dt=2026-12-20").exists()
    assert (tmp_path / "raw" / "adsb" / "dt=2026-12-25").exists()
    assert (tmp_path / "raw" / "adsb" / "dt=2026-12-28").exists()
