"""Streamlit entrypoint for the Automotive Recall dashboard."""

import os

import streamlit as st

from dashboards.pages import (
    data_quality,
    executive_overview,
    pipeline_monitoring,
    recall_analytics,
)

st.set_page_config(
    page_title="Automotive Recall Intelligence",
    page_icon=":car:",
    layout="wide",
)

duckdb_path = os.getenv(
    "DUCKDB_PATH",
    r"C:\Projects_NeST\Vehicle_recall\duckDB",
)

st.sidebar.title("Recall Intelligence")
page = st.sidebar.radio(
    "Navigation",
    [
        "Executive Overview",
        "Recall Analytics",
        "Data Quality",
        "Pipeline Monitoring",
    ],
)

if page == "Executive Overview":
    executive_overview.render(duckdb_path)
elif page == "Recall Analytics":
    recall_analytics.render(duckdb_path)
elif page == "Data Quality":
    data_quality.render(duckdb_path)
else:
    pipeline_monitoring.render(duckdb_path)
