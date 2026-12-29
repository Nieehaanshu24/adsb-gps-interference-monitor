{{ config(materialized='table') }}

WITH quality_summaries AS (
    SELECT
        date_utc::DATE AS date_key,
        total_rows AS raw_rows,
        clean_rows,
        quarantined_rows
    FROM read_json_auto('{{ env_var("DATA_DIR", "../data") }}/clean/adsb/dt=*/_quality_summary.json')
),

clean_breakdown AS (
    SELECT
        DATE_TRUNC('day', observed_at_utc)::DATE AS date_key,
        COUNT(*) FILTER (WHERE pos_type IN ('adsb_icao', 'adsb_icao_nt')) AS adsb_icao_rows,
        COUNT(*) FILTER (WHERE pos_type NOT IN ('adsb_icao', 'adsb_icao_nt')) AS excluded_non_adsb_rows
    FROM read_parquet('{{ env_var("DATA_DIR", "../data") }}/clean/adsb/dt=*/*.parquet', hive_partitioning=true)
    GROUP BY DATE_TRUNC('day', observed_at_utc)::DATE
)

SELECT
    q.date_key,
    q.raw_rows,
    q.clean_rows,
    q.quarantined_rows,
    b.adsb_icao_rows,
    b.excluded_non_adsb_rows
FROM quality_summaries q
LEFT JOIN clean_breakdown b USING (date_key)
ORDER BY q.date_key
