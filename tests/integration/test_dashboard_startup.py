from pathlib import Path

from streamlit.testing.v1 import AppTest


def test_dashboard_app_starts():
    app_path = Path(__file__).resolve().parents[2] / "dashboards" / "app.py"
    app = AppTest.from_file(app_path)
    app.run(timeout=10)
    assert not app.exception
