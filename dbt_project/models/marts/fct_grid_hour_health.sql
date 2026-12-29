{{ config(materialized='table') }}

WITH aircraft_rollup AS (
    SELECT * FROM {{ ref('fct_aircraft_cell_hour') }}
)

SELECT
    date_utc AS date_key,
    hour_utc,
    cell_key,
    lat_bin,
    lon_bin,
    COUNT(DISTINCT icao) AS distinct_aircraft,
    COUNT(DISTINCT icao) FILTER (WHERE is_aircraft_degraded) AS degraded_aircraft,
    ROUND(
        COUNT(DISTINCT icao) FILTER (WHERE is_aircraft_degraded)::DOUBLE
        / NULLIF(COUNT(DISTINCT icao), 0),
        4
    ) AS pct_degraded,
    CASE
        WHEN COUNT(DISTINCT icao) < 5 THEN 'unknown_coverage'
        ELSE 'sufficient'
    END AS coverage_status,
    CASE
        WHEN COUNT(DISTINCT icao) >= 5
         AND COUNT(DISTINCT icao) FILTER (WHERE is_aircraft_degraded) >= 3
         AND (COUNT(DISTINCT icao) FILTER (WHERE is_aircraft_degraded)::DOUBLE / COUNT(DISTINCT icao)) >= 0.25
        THEN TRUE
        ELSE FALSE
    END AS is_affected_cell_hour
FROM aircraft_rollup
GROUP BY date_utc, hour_utc, cell_key, lat_bin, lon_bin
