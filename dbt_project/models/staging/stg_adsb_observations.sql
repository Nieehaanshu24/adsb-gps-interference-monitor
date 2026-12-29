{{ config(materialized='view') }}

WITH clean_source AS (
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
        adsb_version
    FROM read_parquet('{{ env_var("DATA_DIR", "../data") }}/clean/adsb/dt=*/*.parquet', hive_partitioning=true)
)

SELECT
    icao,
    aircraft_type,
    observed_at_utc,
    DATE_TRUNC('day', observed_at_utc)::DATE AS date_utc,
    DATE_TRUNC('hour', observed_at_utc) AS hour_utc,
    lat,
    lon,
    FLOOR(lat)::INTEGER AS lat_bin,
    FLOOR(lon)::INTEGER AS lon_bin,
    CAST(FLOOR(lat)::INTEGER AS VARCHAR) || '_' || CAST(FLOOR(lon)::INTEGER AS VARCHAR) AS cell_key,
    alt_baro_ft,
    is_ground,
    pos_type,
    nac_p,
    nic,
    rc,
    adsb_version,
    (nac_p IS NOT NULL OR nic IS NOT NULL) AS has_nav_indicator,
    CASE
        WHEN (nac_p IS NOT NULL AND nac_p <= 6)
          OR (nic IS NOT NULL AND nic <= 6)
        THEN TRUE
        ELSE FALSE
    END AS is_degraded
FROM clean_source
WHERE pos_type IN ('adsb_icao', 'adsb_icao_nt')
