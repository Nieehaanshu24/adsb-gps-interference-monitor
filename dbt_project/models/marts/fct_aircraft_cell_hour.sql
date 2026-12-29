{{ config(materialized='table') }}

WITH per_aircraft_cell_hour AS (
    SELECT
        date_utc,
        hour_utc,
        cell_key,
        lat_bin,
        lon_bin,
        icao,
        COUNT(*) AS obs_count,
        COUNT(*) FILTER (WHERE is_degraded) AS degraded_obs_count,
        MIN(nac_p) AS min_nac_p,
        MIN(nic) AS min_nic
    FROM {{ ref('stg_adsb_observations') }}
    WHERE has_nav_indicator
    GROUP BY date_utc, hour_utc, cell_key, lat_bin, lon_bin, icao
)

SELECT
    date_utc,
    hour_utc,
    cell_key,
    lat_bin,
    lon_bin,
    icao,
    obs_count,
    degraded_obs_count,
    min_nac_p,
    min_nic,
    (degraded_obs_count >= 2 OR degraded_obs_count * 2 > obs_count) AS is_aircraft_degraded
FROM per_aircraft_cell_hour
