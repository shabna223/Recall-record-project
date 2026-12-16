"""Validation tests for Docker startup, app/main.py entrypoint, and 200-line limit."""

from pathlib import Path

from app.main import parse_args

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_dockerfile_uses_app_main_and_no_start_py():
    dockerfile_text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert 'CMD ["python", "-m", "app.main"]' in dockerfile_text
    assert "start.py" not in dockerfile_text


def test_main_cli_modes():
    assert parse_args(["--mode", "all"]).mode == "all"
    assert parse_args(["--mode", "ingest"]).mode == "ingest"
    assert parse_args(["--mode", "silver"]).mode == "silver"
    assert parse_args(["--mode", "consume"]).mode == "consume"


def test_all_production_python_files_within_200_lines():
    app_dir = REPO_ROOT / "app"
    for py_file in app_dir.rglob("*.py"):
        line_count = len(py_file.read_text(encoding="utf-8").splitlines())
        assert line_count <= 200, f"{py_file} exceeds 200 lines ({line_count})"
