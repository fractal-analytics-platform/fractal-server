from unittest.mock import MagicMock

import pytest

from fractal_server.runner.executors.slurm_ssh import runner as runner_module
from fractal_server.runner.executors.slurm_ssh.runner import SlurmSSHRunner


def _get_runner() -> SlurmSSHRunner:
    # Skip `__init__`, which requires a working SSH connection
    runner = SlurmSSHRunner.__new__(SlurmSSHRunner)
    runner.fractal_ssh = MagicMock()
    return runner


def test_fetch_artifacts_retry(monkeypatch):
    monkeypatch.setattr(runner_module.time, "sleep", lambda _: None)
    runner = _get_runner()
    runner.fractal_ssh.check_connection.side_effect = OSError("reconnect")

    # Success after one failure
    runner._fetch_artifacts_impl = MagicMock(side_effect=[OSError("x"), None])
    runner._fetch_artifacts([MagicMock()])
    assert runner._fetch_artifacts_impl.call_count == 2

    # Failure on all attempts
    runner._fetch_artifacts_impl = MagicMock(side_effect=OSError("x"))
    with pytest.raises(OSError, match="x"):
        runner._fetch_artifacts([MagicMock()])
    assert runner._fetch_artifacts_impl.call_count == 5


def test_run_squeue_unexpected_error():
    runner = _get_runner()
    runner.fractal_ssh.run_command.side_effect = ValueError("x")
    stdout = runner.run_squeue(job_ids=[1, 2])
    assert (
        stdout == "1 FRACTAL_STATUS_PLACEHOLDER\n2 FRACTAL_STATUS_PLACEHOLDER"
    )
