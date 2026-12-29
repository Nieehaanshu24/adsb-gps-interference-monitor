"""Project configuration and threshold constants."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    """Centralized settings loaded from environment variables."""

    data_dir: Path = Path(os.getenv("DATA_DIR", "./data"))
    duckdb_path: Path = Path(os.getenv("DUCKDB_PATH", "./data/adsb.duckdb"))
    retention_days: int = int(os.getenv("RETENTION_DAYS", "7"))
    adsb_repo: str = os.getenv("ADSB_REPO", "adsblol/globe_history_2026")

    # Source filtering: only direct onboard ADS-B reflects aircraft GPS health
    allowed_pos_types: tuple[str, ...] = ("adsb_icao", "adsb_icao_nt")

    # Quality gate bounds
    min_lat: float = -90.0
    max_lat: float = 90.0
    min_lon: float = -180.0
    max_lon: float = 180.0
    min_nac_p: int = 0
    max_nac_p: int = 11
    min_nic: int = 0
    max_nic: int = 11

    # Detection thresholds (documented in docs/methodology.md)
    degraded_nac_p_max: int = 6
    degraded_nic_max: int = 6
    min_aircraft_per_cell_hour: int = 5
    area_min_degraded_aircraft: int = 3
    area_min_pct_degraded: float = 0.25
    high_confidence_min_aircraft: int = 10
    high_confidence_min_pct: float = 0.50


def get_settings() -> Settings:
    """Return an immutable Settings instance."""
    return Settings()
