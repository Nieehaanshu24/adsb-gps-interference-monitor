"""Retention cleanup for partitioned raw, clean, and quarantine Parquet directories."""

from __future__ import annotations

import argparse
import logging
import shutil
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from src.config import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("retention")


def enforce_retention(
    retention_days: int | None = None,
    reference_date: date | None = None,
    data_dir: Path | None = None,
    dry_run: bool = False,
) -> list[str]:
    """Delete dt=YYYY-MM-DD partition folders older than retention_days."""
    settings = get_settings()
    keep_days = retention_days if retention_days is not None else settings.retention_days
    base_dir = data_dir if data_dir is not None else settings.data_dir
    ref_date = reference_date if reference_date is not None else datetime.now(timezone.utc).date()
    cutoff = ref_date - timedelta(days=keep_days)

    removed: list[str] = []
    for layer in ("raw", "clean", "quarantine"):
        layer_dir = base_dir / layer / "adsb"
        if not layer_dir.exists():
            continue
        for part_dir in sorted(layer_dir.glob("dt=*")):
            if not part_dir.is_dir():
                continue
            date_part = part_dir.name.replace("dt=", "").replace(".tmp", "")
            try:
                part_date = date.fromisoformat(date_part)
            except ValueError:
                continue
            if part_date < cutoff:
                if dry_run:
                    logger.info("[DRY RUN] Would remove %s", part_dir)
                else:
                    shutil.rmtree(part_dir)
                    logger.info("Removed expired partition %s", part_dir)
                removed.append(part_dir.as_posix())
    return removed


def main() -> None:
    parser = argparse.ArgumentParser(description="Enforce Parquet partition retention limit.")
    parser.add_argument("--dry-run", action="store_true", help="List partitions to delete without deleting")
    args = parser.parse_args()
    enforce_retention(dry_run=args.dry_run)


if __name__ == "__main__":
    main()
