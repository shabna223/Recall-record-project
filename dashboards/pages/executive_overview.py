"""Executive overview dashboard page."""

import streamlit as st

from dashboards.duckdb_queries import DashboardQueries


def render(duckdb_path: str) -> None:
    st.title("Executive Overview")
    queries = DashboardQueries(duckdb_path)

    try:
        summary = queries.overview()
        runs = queries.pipeline_runs()
    except Exception as exc:
        st.error(f"Unable to read dashboard data: {exc}")
        return

    latest_status = "No run"
    if not runs.empty:
        latest_status = str(runs.iloc[0]["status"]).upper()

    columns = st.columns(5)
    columns[0].metric("Recall Records", summary["recall_count"])
    columns[1].metric("Campaigns", summary["campaign_count"])
    columns[2].metric("Manufacturers", summary["manufacturer_count"])
    columns[3].metric("Vehicle Models", summary["vehicle_model_count"])
    columns[4].metric("Model Years", summary["model_year_count"])

    st.subheader("Latest Pipeline Status")
    st.write(f"**Status:** {latest_status}")
    if not runs.empty:
        st.dataframe(runs.head(10), use_container_width=True)
