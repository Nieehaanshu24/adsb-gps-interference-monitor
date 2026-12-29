{{ config(materialized='table') }}

SELECT
    icao,
    MAX(aircraft_type) AS aircraft_type,
    MAX(adsb_version) AS adsb_version
FROM {{ ref('stg_adsb_observations') }}
GROUP BY icao
