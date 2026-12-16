import duckdb

from dashboards.duckdb_queries import DashboardQueries


def test_dashboard_queries_use_real_gold_tables(tmp_path):
    db_path = str(tmp_path / "dashboard.duckdb")
    connection = duckdb.connect(db_path)
    try:
        connection.execute(
            "CREATE TABLE gold_recall_summary "
            "(recall_count BIGINT, campaign_count BIGINT, "
            "manufacturer_count BIGINT, vehicle_model_count BIGINT, "
            "model_year_count BIGINT)"
        )
        connection.execute(
            "INSERT INTO gold_recall_summary VALUES "
            "(90, 66, 16, 16, 6)"
        )
    finally:
        connection.close()

    summary = DashboardQueries(db_path).overview()
    assert summary["recall_count"] == 90
    assert summary["campaign_count"] == 66
    assert summary["manufacturer_count"] == 16


def test_component_counts_join_facts_to_component_dimension(tmp_path):
    db_path = str(tmp_path / "dashboard.duckdb")
    connection = duckdb.connect(db_path)
    try:
        connection.execute(
            "CREATE TABLE main.fact_vehicle_recalls "
            "(component_key VARCHAR)"
        )
        connection.execute(
            "CREATE TABLE main.dim_recall_component "
            "(component_key VARCHAR, component_name VARCHAR)"
        )
        connection.execute(
            "INSERT INTO main.dim_recall_component VALUES "
            "('c1', 'Electrical System'), "
            "('c2', 'Equipment')"
        )
        connection.execute(
            "INSERT INTO main.fact_vehicle_recalls VALUES "
            "('c1'), ('c1'), ('c2')"
        )
    finally:
        connection.close()

    counts = DashboardQueries(db_path).component_counts()
    assert counts.to_dict("records") == [
        {"component_name": "Electrical System", "recall_count": 2},
        {"component_name": "Equipment", "recall_count": 1},
    ]
