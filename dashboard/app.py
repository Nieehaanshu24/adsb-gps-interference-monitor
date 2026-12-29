"""Streamlit dashboard for ADS-B GPS Interference Detection."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "./data/adsb.duckdb")
DATA_DIR = os.getenv("DATA_DIR", "./data")

st.set_page_config(
    page_title="ADS-B GPS Interference Monitor",
    layout="wide",
)

st.title("ADS-B GPS Interference Monitor")
st.caption(
    "Detects likely onboard GPS quality degradation (NACp / NIC) from direct ADS-B (`adsb_icao`) signals. "
    "Does **not** claim physical or geopolitical causes. Thin receiver coverage (< 5 aircraft/cell-hour) is labeled "
    "`unknown_coverage`, never `safe`."
)


@st.cache_resource
def get_connection(db_path: str) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(db_path, read_only=True)


if not Path(DUCKDB_PATH).exists():
    st.error(f"DuckDB database not found at `{DUCKDB_PATH}`. Run the pipeline first.")
    st.stop()

con = get_connection(DUCKDB_PATH)

page = st.sidebar.radio(
    "Navigation",
    ["Event Map & Timeline", "Evidence per Event", "Pipeline Health"],
)

st.sidebar.markdown("---")
st.sidebar.markdown(
    "**Data Attribution**\n\n"
    "Aircraft trace data from [adsb.lol](https://adsb.lol) (`globe_history`), "
    "licensed under **ODbL**."
)

if page == "Event Map & Timeline":
    st.header("Event Map & Timeline")

    events_df = con.execute(
        """
        SELECT *
        FROM main_marts.fct_interference_events
        ORDER BY affected_aircraft_count DESC, start_utc
        """
    ).df()

    grid_df = con.execute(
        """
        SELECT
            hour_utc,
            coverage_status,
            is_affected_cell_hour,
            COUNT(*) AS cell_hours
        FROM main_marts.fct_grid_hour_health
        GROUP BY 1, 2, 3
        ORDER BY 1
        """
    ).df()

    col1, col2, col3, col4 = st.columns(4)
    area_df = events_df[events_df["event_classification"] == "area_event"]
    fault_df = events_df[events_df["event_classification"] == "single_aircraft_fault"]
    col1.metric("Area Events", int(len(area_df)))
    col2.metric("High-Confidence Area Events", int((area_df["confidence_level"] == "high").sum()))
    col3.metric("Single-Aircraft Faults", int(len(fault_df)))
    unknown_cells = int(grid_df[grid_df["coverage_status"] == "unknown_coverage"]["cell_hours"].sum())
    col4.metric("Unknown-Coverage Cell-Hours", f"{unknown_cells:,}")

    st.subheader("Filter Events")
    fcol1, fcol2, fcol3 = st.columns(3)
    cls_filter = fcol1.multiselect(
        "Classification",
        ["area_event", "single_aircraft_fault"],
        default=["area_event"],
    )
    conf_filter = fcol2.multiselect(
        "Confidence Level",
        ["high", "medium", "low"],
        default=["high", "medium"],
    )
    min_ac = fcol3.slider("Min Affected Aircraft", min_value=1, max_value=100, value=3)

    filtered = events_df[
        events_df["event_classification"].isin(cls_filter)
        & events_df["confidence_level"].isin(conf_filter)
        & (events_df["affected_aircraft_count"] >= min_ac)
    ].copy()

    st.subheader(f"Detected Events Map ({len(filtered)} shown)")
    if not filtered.empty:
        map_df = filtered.rename(columns={"center_lat": "lat", "center_lon": "lon"})[["lat", "lon"]]
        st.map(map_df)
        st.dataframe(
            filtered[
                [
                    "event_id",
                    "event_classification",
                    "start_utc",
                    "end_utc",
                    "duration_hours",
                    "peak_cell_count",
                    "center_lat",
                    "center_lon",
                    "affected_aircraft_count",
                    "peak_pct_degraded",
                    "confidence_score",
                    "confidence_level",
                ]
            ],
            use_container_width=True,
        )
    else:
        st.info("No events match the current filters.")

    st.subheader("Hourly Timeline (Affected Cell-Hours, UTC)")
    affected_timeline = (
        grid_df[grid_df["is_affected_cell_hour"] == True]  # noqa: E712
        .groupby("hour_utc", as_index=False)["cell_hours"]
        .sum()
        .set_index("hour_utc")
    )
    if not affected_timeline.empty:
        st.bar_chart(affected_timeline)

elif page == "Evidence per Event":
    st.header("Evidence per Event")

    area_ids = con.execute(
        """
        SELECT event_id
        FROM main_marts.fct_interference_events
        WHERE event_classification = 'area_event'
        ORDER BY affected_aircraft_count DESC
        """
    ).df()["event_id"].tolist()

    if not area_ids:
        st.info("No area events found.")
        st.stop()

    selected_id = st.selectbox("Select Area Event ID", area_ids)

    event_row = con.execute(
        "SELECT * FROM main_marts.fct_interference_events WHERE event_id = ?",
        [selected_id],
    ).df()
    st.dataframe(event_row, use_container_width=True)

    ev_df = con.execute(
        """
        SELECT
            icao,
            cell_key,
            hour_utc,
            obs_count,
            degraded_obs_count,
            min_nac_p,
            min_nic
        FROM main_marts.fct_event_evidence
        WHERE event_id = ?
        ORDER BY hour_utc, degraded_obs_count DESC
        """,
        [selected_id],
    ).df()

    st.subheader(f"Contributing Degraded Aircraft Observations ({len(ev_df)} aircraft-cell-hours)")
    st.dataframe(ev_df, use_container_width=True)

elif page == "Pipeline Health":
    st.header("Pipeline Health & Data Quality")

    health_df = con.execute("SELECT * FROM main_marts.fct_pipeline_health ORDER BY date_key DESC").df()
    st.subheader("Daily Ingestion & Filtering Summary")
    st.dataframe(health_df, use_container_width=True)

    quar_glob = (Path(DATA_DIR) / "quarantine" / "adsb" / "dt=*" / "rejected.parquet").as_posix()
    try:
        q_df = con.execute(
            f"""
            SELECT quarantine_reason, COUNT(*) AS row_count
            FROM read_parquet('{quar_glob}')
            GROUP BY quarantine_reason
            ORDER BY row_count DESC
            """
        ).df()
        st.subheader("Quarantined Rows by Reason")
        st.bar_chart(q_df.set_index("quarantine_reason"))
        st.dataframe(q_df, use_container_width=True)
    except Exception as exc:
        st.warning(f"Could not read quarantine Parquet files: {exc}")
