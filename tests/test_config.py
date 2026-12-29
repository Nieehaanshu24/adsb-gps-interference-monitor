"""Tests for project configuration and threshold invariants."""

from src.config import get_settings


def test_settings_defaults():
    settings = get_settings()
    assert settings.retention_days >= 1
    assert "adsb_icao" in settings.allowed_pos_types
    assert "mlat" not in settings.allowed_pos_types
    assert settings.degraded_nac_p_max == 6
    assert settings.degraded_nic_max == 6
    assert settings.min_aircraft_per_cell_hour == 5
