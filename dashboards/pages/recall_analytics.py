"""Recall analytics dashboard page."""

import plotly.express as px
import streamlit as st

from dashboards.duckdb_queries import DashboardQueries


def render(duckdb_path: str) -> None:
    st.title("Recall Analytics")
    queries = DashboardQueries(duckdb_path)

    try:
        analytics = queries.recall_analytics()
    except Exception as exc:
        st.error(f"Unable to read dashboard data: {exc}")
        return

    manufacturers = analytics["manufacturers"]
    yearly = analytics["yearly"]
    model_year = analytics["model_year"]

    left, right = st.columns(2)
    if not manufacturers.empty:
        left.plotly_chart(
            px.bar(
                manufacturers.head(15),
                x="recall_count",
                y="manufacturer_name",
                orientation="h",
                title="Top Manufacturers",
            ),
            use_container_width=True,
        )
    if not yearly.empty:
        right.plotly_chart(
            px.line(
                yearly,
                x="year_month",
                y="recall_count",
                title="Recall Trend",
            ),
            use_container_width=True,
        )

    left, right = st.columns(2)
    if not model_year.empty:
        left.plotly_chart(
            px.bar(
                model_year,
                x="model_year",
                y="recall_count",
                title="Recalls by Model Year",
            ),
            use_container_width=True,
        )
    try:
        component_counts = queries.component_counts()
    except Exception:
        component_counts = None
        st.error("Unable to calculate component recall counts.")
    if component_counts is not None and not component_counts.empty:
        right.plotly_chart(
            px.bar(
                component_counts,
                x="recall_count",
                y="component_name",
                orientation="h",
                title="Component Distribution",
            ),
            use_container_width=True,
        )
