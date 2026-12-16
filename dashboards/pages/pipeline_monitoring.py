"""Pipeline monitoring dashboard page."""

import streamlit as st

from dashboards.duckdb_queries import DashboardQueries


def render(duckdb_path: str) -> None:
    st.title("Pipeline Monitoring")
    queries = DashboardQueries(duckdb_path)

    try:
        runs = queries.pipeline_runs()
    except Exception as exc:
        st.error(f"Unable to read pipeline metrics: {exc}")
        return

    if runs.empty:
        st.info("No pipeline run history is available.")
        return

    latest = runs.iloc[0]
    columns = st.columns(5)
    columns[0].metric("Latest Status", str(latest["status"]).upper())
    columns[1].metric("Duration (s)", round(float(latest["duration_seconds"]), 2))
    columns[2].metric("Bronze", int(latest["bronze_record_count"]))
    columns[3].metric("Silver", int(latest["silver_record_count"]))
    columns[4].metric("Gold", int(latest["gold_record_count"]))
    st.subheader("Recent Executions")
    st.dataframe(runs, use_container_width=True)
