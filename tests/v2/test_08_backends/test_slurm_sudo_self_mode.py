"""
`SlurmSudoRunner` in self mode (the SLURM user runs fractal-server), without
a cluster: `subprocess.run` is replaced by a fake that records commands.
"""

import os
import pwd
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path

import pytest

from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    parse_existing_slurm_jobs,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    sacct_list_command,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    squeue_list_command,
)
from fractal_server.runner.executors.slurm_common.slurm_job_task_models import (  # noqa
    SlurmJob,
)
from fractal_server.runner.executors.slurm_sudo.runner import SELF_MODE_UMASK
from fractal_server.runner.executors.slurm_sudo.runner import SlurmSudoRunner
from fractal_server.runner.executors.slurm_sudo.runner import _is_current_user
from fractal_server.string_tools import validate_cmd
from tests.fixtures_computational_settings import SLURM_CONFIG

SUDO_PREFIX = ["sudo", "--set-home", "--non-interactive", "-u"]
OTHER_USER = "some-other-user"
CURRENT_USER = pwd.getpwuid(os.geteuid()).pw_name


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
        self.kwargs: list[dict] = []

    def __call__(self, args, **kwargs) -> subprocess.CompletedProcess:
        self.calls.append(args)
        self.kwargs.append(kwargs)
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


def test_is_current_user():
    assert _is_current_user(CURRENT_USER)
    assert not _is_current_user("root")
    assert not _is_current_user("no-such-user-for-fractal")
    assert not _is_current_user("")
    assert not _is_current_user(None)


def test_self_mode(tmp_path: Path, fake_run: FakeSubprocessRun):
    runner = _runner(tmp_path, username=CURRENT_USER)
    assert runner.self_mode
    assert runner._sudo_user is None
    _exercise_runner(runner, tmp_path)

    assert not any("sudo" in args for args in fake_run.calls)
    assert fake_run.calls[0] == shlex.split(
        f"mkdir -p {(tmp_path / 'user').as_posix()}"
    )
    for name in ("mkdir", "sbatch", "cat", "scancel", "squeue"):
        assert fake_run.commands(name), name


def test_self_mode_environment(
    tmp_path: Path, fake_run: FakeSubprocessRun, monkeypatch
):
    """
    In self mode, commands get a clean environment (as with `sudo`), since
    `sbatch` exports it to SLURM jobs, and a fixed umask.
    """
    monkeypatch.setenv("SLURM_JOB_ID", "999")
    monkeypatch.setenv("SLURM_MEM_PER_CPU", "1000")
    monkeypatch.setenv("SBATCH_PARTITION", "other")
    monkeypatch.setenv("JWT_SECRET_KEY", "secret")
    monkeypatch.setenv("LC_ALL", "C.UTF-8")
    monkeypatch.setenv("HOME", "/somewhere/else")
    runner = _runner(tmp_path, username=CURRENT_USER)
    _exercise_runner(runner, tmp_path)
    user = pwd.getpwuid(os.geteuid())
    assert len(fake_run.kwargs) == len(fake_run.calls) > 0
    for kwargs in fake_run.kwargs:
        env = kwargs["env"]
        assert env["PATH"] == os.environ["PATH"]
        assert env["HOME"] == user.pw_dir
        assert env["USER"] == env["LOGNAME"] == user.pw_name
        assert env["LC_ALL"] == "C.UTF-8"
        assert not any(key.startswith(("SLURM_", "SBATCH_")) for key in env)
        assert "JWT_SECRET_KEY" not in env
        assert kwargs["umask"] == SELF_MODE_UMASK == 0o022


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
    # The environment is left to `sudo`
    for kwargs in fake_run.kwargs:
        assert kwargs.get("env") is None
        assert kwargs.get("umask", -1) == -1


def test_self_mode_failing_command(tmp_path: Path, monkeypatch):
    """
    In self mode, a failing command still raises.
    """
    runner = _runner(tmp_path, username=CURRENT_USER)

    def _fail(args, **kwargs):
        return subprocess.CompletedProcess(
            args=args, returncode=1, stdout="", stderr="sbatch: error"
        )

    monkeypatch.setattr(subprocess, "run", _fail)
    with pytest.raises(RuntimeError, match="sbatch: error"):
        runner._run_remote_cmd("sbatch --parsable /some/script.sh")


ROOT = "/remote/proj_v2_0000001_wf_0000001_job_0000001_20261217_100000"
SACCT_STDOUT = (
    f"100|COMPLETED|{ROOT}/0_task/non_par-slurm-%j.out\n"
    f"101|CANCELLED by 90531|{ROOT}/1_task/par-000000-slurm-%j.out\n"
    f"102|RUNNING|{ROOT}/1_task/par-000001-slurm-%j.out\n"
    # Other Fractal job, other file, non-Fractal job, array job
    f"103|COMPLETED|{ROOT}_x/1_task/par-000000-slurm-%j.out\n"
    f"104|COMPLETED|{ROOT}/1_task/par-000000-slurm-%j.err\n"
    "105|COMPLETED|/home/user/slurm-%j.out\n"
    f"106_1|COMPLETED|{ROOT}/1_task/par-000002-slurm-%j.out\n"
)
# Fields padded as by `squeue --Format`
SQUEUE_STDOUT = (
    f"102 COMPLETING {ROOT}/1_task/par-000001-slurm-%j.out \n"
    f"107 PENDING    {ROOT}/1_task/par-000003-slurm-%j.out \n"
)


def test_parse_existing_slurm_jobs():
    jobs = parse_existing_slurm_jobs(
        sacct_stdout=SACCT_STDOUT,
        squeue_stdout=SQUEUE_STDOUT,
        job_root=f"{ROOT}/",
    )
    assert sorted(
        (job.slurm_job_id, job.state, job.subfolder, job.prefix) for job in jobs
    ) == [
        ("100", "COMPLETED", "0_task", "non_par"),
        ("101", "CANCELLED", "1_task", "par-000000"),
        # The current state (`squeue`) wins
        ("102", "COMPLETING", "1_task", "par-000001"),
        ("107", "PENDING", "1_task", "par-000003"),
    ]
    assert (
        parse_existing_slurm_jobs(
            sacct_stdout="", squeue_stdout="", job_root=ROOT
        )
        == []
    )


def test_list_commands():
    assert squeue_list_command(user="me") == (
        "squeue --noheader --states=all --user me "
        "--Format='JobID: ,State: ,STDOUT: '"
    )
    # 2027-01-15T08:00:00Z, two hours and five seconds before now
    since = 1_800_000_000
    now = 1_800_007_205
    assert sacct_list_command(user="me", since=since, now=now) == (
        "sacct --noheader --parsable2 --allocations --user me "
        "--starttime now-7205seconds --format=JobID,State,StdOut"
    )
    # Never in the future
    assert "--starttime now-0seconds " in sacct_list_command(
        user="me", since=now + 10, now=now
    )
    # By default, relative to the current time
    start = sacct_list_command(user="me", since=int(time.time()) - 60)
    seconds = int(re.search(r"now-(\d+)seconds", start).group(1))
    assert 60 <= seconds < 120
    # Valid for `_run_command_as_user`
    validate_cmd(squeue_list_command(user="me"))
    validate_cmd(sacct_list_command(user="me", since=since))


@pytest.mark.parametrize("self_mode", [True, False])
def test_list_existing_slurm_jobs(tmp_path: Path, monkeypatch, self_mode):
    username = CURRENT_USER if self_mode else OTHER_USER
    job_root = (tmp_path / "user").as_posix()
    calls = []

    def fake_run(args, **kwargs):
        calls.append(args)
        cmd = _strip_sudo(args)
        stdout = {
            "sacct": SACCT_STDOUT.replace(ROOT, job_root),
            "squeue": SQUEUE_STDOUT.replace(ROOT, job_root),
        }.get(cmd[0], "")
        return subprocess.CompletedProcess(
            args=args, returncode=0, stdout=stdout, stderr=""
        )

    monkeypatch.setattr(subprocess, "run", fake_run)
    runner = _runner(tmp_path, username=username)
    calls.clear()
    jobs = runner._list_existing_slurm_jobs(since=1_800_000_000)
    assert sorted(job.slurm_job_id for job in jobs) == [
        "100",
        "101",
        "102",
        "107",
    ]
    sacct, squeue = calls
    for args in (sacct, squeue):
        assert (args[0] == "sudo") is not self_mode
        cmd = _strip_sudo(args)
        assert cmd[cmd.index("--user") + 1] == username
    assert _strip_sudo(sacct)[0] == "sacct"
    assert _strip_sudo(squeue)[0] == "squeue"
