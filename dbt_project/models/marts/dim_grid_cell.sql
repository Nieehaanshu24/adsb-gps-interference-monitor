{{ config(materialized='table') }}

SELECT DISTINCT
    cell_key,
    lat_bin,
    lon_bin,
    lat_bin + 0.5 AS center_lat,
    lon_bin + 0.5 AS center_lon
FROM {{ ref('stg_adsb_observations') }}
