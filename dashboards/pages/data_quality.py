"""Data quality dashboard page."""

import streamlit as st

from dashboards.duckdb_queries import DashboardQueries


def render(duckdb_path: str) -> None:
    st.title("Data Quality")
    queries = DashboardQueries(duckdb_path)

    try:
        metrics = queries.quality_metrics()
    except Exception as exc:
        st.error(f"Unable to read quality metrics: {exc}")
        return

    if metrics.empty:
        st.info("No Silver quality metrics are available.")
        return

    latest = metrics.iloc[-1]
    columns = st.columns(5)
    columns[0].metric("Processed", int(latest["total_records_read"]))
    columns[1].metric("Valid", int(latest["valid_records"]))
    columns[2].metric("Rejected", int(latest["rejected_records"]))
    columns[3].metric("Duplicates", int(latest["duplicate_records_identified"]))
    columns[4].metric("Pass %", float(latest["data_quality_pass_pct"]))
    st.dataframe(metrics, use_container_width=True)
