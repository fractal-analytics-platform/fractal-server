"""
`SlurmSudoRunner` in self mode (the SLURM user runs fractal-server), without
a cluster: `subprocess.run` is replaced by a fake that records commands.
"""

import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.runner.executors.slurm_common.slurm_job_task_models import (  # noqa
    SlurmJob,
)
from fractal_server.runner.executors.slurm_sudo.runner import SlurmSudoRunner
from fractal_server.runner.executors.slurm_sudo.runner import _get_current_user
from tests.fixtures_computational_settings import SLURM_CONFIG

SUDO_PREFIX = ["sudo", "--set-home", "--non-interactive", "-u"]
OTHER_USER = "some-other-user"


def _strip_sudo(args: list[str]) -> list[str]:
    if args[0] == "sudo":
        return args[len(SUDO_PREFIX) + 1 :]
    return args


class FakeSubprocessRun:
    """
    Record the commands passed to `subprocess.run` and fake their outcome.
    """

    def __init__(self):
        self.calls: list[list[str]] = []

    def __call__(self, args, **kwargs) -> subprocess.CompletedProcess:
        self.calls.append(args)
        cmd = _strip_sudo(args)
        stdout = ""
        match cmd[0]:
            case "mkdir":
                Path(cmd[-1]).mkdir(parents=True, exist_ok=True)
            case "sbatch":
                stdout = "12345\n"
            case "cat":
                stdout = f"content of {cmd[1]}"
        return subprocess.CompletedProcess(
            args=args, returncode=0, stdout=stdout, stderr=""
        )

    def commands(self, name: str) -> list[list[str]]:
        """
        Calls of the command `name`, with or without `sudo`.
        """
        return [args for args in self.calls if _strip_sudo(args)[0] == name]


@pytest.fixture
def fake_run(monkeypatch) -> FakeSubprocessRun:
    fake = FakeSubprocessRun()
    monkeypatch.setattr(subprocess, "run", fake)
    return fake


def _runner(tmp_path: Path, username: str) -> SlurmSudoRunner:
    resource = Resource(
        id=1,
        name="resource",
        type=ResourceType.SLURM_SUDO,
        jobs_local_dir=(tmp_path / "jobs").as_posix(),
        tasks_local_dir=(tmp_path / "tasks").as_posix(),
        jobs_slurm_python_worker=sys.executable,
        jobs_runner_config=SLURM_CONFIG,
        jobs_poll_interval=0,
        tasks_python_config={},
        tasks_pixi_config={},
    )
    profile = Profile(
        name="profile",
        resource_id=1,
        resource_type=ResourceType.SLURM_SUDO,
        username=username,
    )
    return SlurmSudoRunner(
        root_dir_local=tmp_path / "server",
        root_dir_remote=tmp_path / "user",
        user_cache_dir=(tmp_path / "cache").as_posix(),
        resource=resource,
        profile=profile,
        fractal_job_id=1,
        resource_id=1,
    )


def _exercise_runner(runner: SlurmSudoRunner, tmp_path: Path) -> None:
    """
    Run every command that `SlurmSudoRunner` runs as the SLURM user.
    """
    runner._mkdir_remote_folder((tmp_path / "user" / "0_task").as_posix())
    stdout = runner._run_remote_cmd("sbatch --parsable /some/script.sh")
    assert stdout == "12345\n"
    slurm_job = SlurmJob(
        slurm_job_id="12345",
        prefix="non_par",
        workdir_local=tmp_path / "server" / "0_task",
        workdir_remote=tmp_path / "user" / "0_task",
        tasks=[],
    )
    slurm_job.workdir_local.mkdir(parents=True)
    runner._fetch_artifacts_single_job(slurm_job)
    assert Path(slurm_job.slurm_stdout_local).read_text() == (
        f"content of {slurm_job.slurm_stdout_remote}"
    )
    runner.jobs = {slurm_job.slurm_job_id: slurm_job}
    assert runner.scancel_jobs() == ["12345"]
    runner.run_squeue(job_ids=["12345"])


def test_get_current_user():
    import getpass

    assert _get_current_user() == getpass.getuser()


def test_self_mode(tmp_path: Path, fake_run: FakeSubprocessRun):
    runner = _runner(tmp_path, username=_get_current_user())
    assert runner.self_mode
    assert runner._sudo_user is None
    _exercise_runner(runner, tmp_path)

    assert not any("sudo" in args for args in fake_run.calls)
    assert fake_run.calls[0] == shlex.split(
        f"mkdir -p {(tmp_path / 'user').as_posix()}"
    )
    for name in ("mkdir", "sbatch", "cat", "scancel", "squeue"):
        assert fake_run.commands(name), name


def test_sudo_mode(tmp_path: Path, fake_run: FakeSubprocessRun):
    runner = _runner(tmp_path, username=OTHER_USER)
    assert not runner.self_mode
    assert runner._sudo_user == OTHER_USER
    _exercise_runner(runner, tmp_path)

    # Commands run as the SLURM user go through `sudo -u`, as before
    for name in ("mkdir", "sbatch", "cat", "scancel"):
        calls = fake_run.commands(name)
        assert calls, name
        for args in calls:
            assert args[: len(SUDO_PREFIX) + 1] == SUDO_PREFIX + [OTHER_USER]
    # `squeue` runs as the user who runs fractal-server
    (squeue,) = fake_run.commands("squeue")
    assert squeue[0] == "squeue"


def test_self_mode_failing_command(tmp_path: Path, monkeypatch):
    """
    In self mode, a failing command still raises.
    """
    runner = _runner(tmp_path, username=_get_current_user())

    def _fail(args, **kwargs):
        return subprocess.CompletedProcess(
            args=args, returncode=1, stdout="", stderr="sbatch: error"
        )

    monkeypatch.setattr(subprocess, "run", _fail)
    with pytest.raises(RuntimeError, match="sbatch: error"):
        runner._run_remote_cmd("sbatch --parsable /some/script.sh")
