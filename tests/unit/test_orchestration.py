from unittest.mock import MagicMock, patch

from orchestration.tasks import _run_dbt


def test_run_dbt_passes_project_and_profile_directories():
    completed = MagicMock(stdout="dbt completed")
    with patch("orchestration.tasks.subprocess.run", return_value=completed) as run:
        output = _run_dbt("test")

    assert output == "dbt completed"
    command = run.call_args.args[0]
    assert command[1:2] == ["test"]
    assert "--project-dir" in command
    assert "--profiles-dir" in command
    assert run.call_args.kwargs["check"] is True
