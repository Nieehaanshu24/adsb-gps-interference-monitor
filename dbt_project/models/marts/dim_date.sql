{{ config(materialized='table') }}

SELECT DISTINCT
    date_utc AS date_key,
    date_utc,
    STRFTIME(date_utc, '%A') AS day_of_week,
    EXTRACT(ISODOW FROM date_utc) IN (6, 7) AS is_weekend
FROM {{ ref('stg_adsb_observations') }}
