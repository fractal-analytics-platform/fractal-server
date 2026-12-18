"""
Adoption of existing SLURM jobs by `SlurmSSHRunner` (resume), with a fake
command runner instead of SSH: the "remote" host is this machine, and a fake
cluster answers `sbatch`, `squeue` and `sacct`.
"""

import json
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.runner.detach import clear_detach_request
from fractal_server.runner.detach import request_detach
from fractal_server.runner.exceptions import JobDetached
from fractal_server.runner.executors.slurm_ssh.runner import SlurmSSHRunner
from tests.fixtures_computational_settings import SLURM_CONFIG
from tests.v2._aux_runner import get_default_slurm_config

from .aux_unit_runner import *  # noqa
from .aux_unit_runner import ZARR_URLS
from .aux_unit_runner import ZARR_URLS_AND_PARAMETER
from .aux_unit_runner import get_dummy_task_files
from .test_slurm_adopt import _runner_kwargs

USERNAME = "ssh-user"


class FakeSSH:
    """
    `FractalSSH` stand-in: commands run on this machine, except the SLURM
    ones, answered by a fake cluster where jobs run until `finish` is called.
    """

    def __init__(self):
        self.commands: list[str] = []
        self.sent: list[str] = []
        self.next_id = 100
        # SLURM job ID -> [state, stdout path, script path]
        self.cluster: dict[str, list[str]] = {}
        self.on_squeue = None

    def check_connection(self) -> None:
        pass

    def mkdir(self, *, folder: str, parents: bool = True) -> None:
        Path(folder).mkdir(parents=parents, exist_ok=True)

    def send_file(self, *, local: str, remote: str, **kwargs) -> None:
        self.sent.append(remote)
        shutil.copy(local, remote)

    def fetch_file(self, *, remote: str, local: str, **kwargs) -> None:
        shutil.copy(remote, local)

    def write_remote_file(self, *, path: str, content: str, **kwargs) -> None:
        Path(path).write_text(content)

    def finish(self, slurm_job_id: str) -> None:
        """
        Complete a SLURM job, writing its outputs as the worker would.
        """
        state, _, script = self.cluster[slurm_job_id]
        for output_file in re.findall(
            r"--output-file (\S+)", Path(script).read_text()
        ):
            Path(output_file).write_text(json.dumps([True, slurm_job_id]))
        self.cluster[slurm_job_id][0] = "COMPLETED"

    def run_command(self, *, cmd: str, **kwargs) -> str:
        self.commands.append(cmd)
        args = shlex.split(cmd)
        match args[0]:
            case "sbatch":
                script = args[-1]
                (stdout,) = re.findall(
                    r"#SBATCH --out=(\S+)", Path(script).read_text()
                )
                slurm_job_id = str(self.next_id)
                self.next_id += 1
                self.cluster[slurm_job_id] = ["RUNNING", stdout, script]
                return f"{slurm_job_id}\n"
            case "squeue" if "--jobs" in cmd or "--jobs=" in cmd:
                if self.on_squeue is not None:
                    self.on_squeue()
                return "\n".join(
                    f"{job_id} {state}"
                    for job_id, (state, _, _) in self.cluster.items()
                    if state == "RUNNING"
                )
            case "squeue":
                assert args[args.index("--user") + 1] == USERNAME
                return "\n".join(
                    f"{job_id} {state} {stdout} "
                    for job_id, (state, stdout, _) in self.cluster.items()
                    if state == "RUNNING"
                )
            case "sacct":
                assert args[args.index("--user") + 1] == USERNAME
                return "\n".join(
                    f"{job_id}|{state}|{stdout}"
                    for job_id, (state, stdout, _) in self.cluster.items()
                )
            case _:
                return subprocess.run(
                    args, check=True, capture_output=True, text=True
                ).stdout


def _ssh_runner(fake_ssh: FakeSSH, **kwargs) -> SlurmSSHRunner:
    resource = Resource(
        id=kwargs["resource_id"],
        name="resource",
        type=ResourceType.SLURM_SSH,
        host="fake-host",
        jobs_local_dir="/jobs",
        tasks_local_dir="/tasks",
        jobs_slurm_python_worker=sys.executable,
        jobs_runner_config=SLURM_CONFIG,
        jobs_poll_interval=0,
        tasks_python_config={},
        tasks_pixi_config={},
    )
    profile = Profile(
        name="profile",
        resource_id=resource.id,
        resource_type=ResourceType.SLURM_SSH,
        username=USERNAME,
        ssh_key_path="/key",
        jobs_remote_dir="/remote",
        tasks_remote_dir="/remote",
    )
    tmp_path = kwargs["tmp_path"]
    return SlurmSSHRunner(
        fractal_ssh=fake_ssh,
        root_dir_local=tmp_path / "server",
        root_dir_remote=tmp_path / "user",
        user_cache_dir=(tmp_path / "cache").as_posix(),
        resource=resource,
        profile=profile,
        fractal_job_id=kwargs["fractal_job_id"],
        resource_id=resource.id,
        adopt_since=kwargs.get("adopt_since"),
    )


async def test_slurm_ssh_adopt(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_multisubmit,
    valid_user_id,
):
    _, history_unit_ids, wftask_id = history_mock_for_multisubmit
    runner_kwargs = await _runner_kwargs(db, tmp_path, history_run_mock.job_id)
    list_task_files = [
        get_dummy_task_files(
            tmp_path, component=str(ind), prefix=f"par-{ind:06d}", is_slurm=True
        )
        for ind in range(len(ZARR_URLS))
    ]

    def _multisubmit(runner: SlurmSSHRunner):
        return runner.multisubmit(
            base_command="true",
            workflow_task_order=0,
            workflow_task_id=wftask_id,
            task_name="fake-task-name",
            list_parameters=ZARR_URLS_AND_PARAMETER,
            history_unit_ids=history_unit_ids,
            list_task_files=list_task_files,
            task_type="parallel",
            config=get_default_slurm_config(),
            user_id=valid_user_id,
        )

    # Interrupted run: the server stops (detach) while SLURM jobs run
    fake_ssh = FakeSSH()
    fake_ssh.on_squeue = request_detach
    try:
        with _ssh_runner(fake_ssh, **runner_kwargs) as runner:
            with pytest.raises(JobDetached):
                _multisubmit(runner)
    finally:
        clear_detach_request()
    assert list(fake_ssh.cluster) == ["100", "101", "102", "103"]
    workdir_remote = list_task_files[0].wftask_subfolder_remote

    # While the server is down: two SLURM jobs complete, one keeps running
    # and the last one disappears (e.g. purged by SLURM)
    fake_ssh.finish("100")
    fake_ssh.finish("101")
    del fake_ssh.cluster["103"]
    # A remote file of a running job, that the resume must not overwrite
    running_input = workdir_remote / "par-000002-2-input.json"
    assert running_input.exists()
    running_input.write_text("in use by the running SLURM job")
    fake_ssh.commands.clear()
    fake_ssh.sent.clear()

    # Resume: running jobs complete at the first poll
    def _finish_running_jobs():
        for job_id, (state, _, _) in list(fake_ssh.cluster.items()):
            if state == "RUNNING":
                fake_ssh.finish(job_id)

    fake_ssh.on_squeue = _finish_running_jobs
    with _ssh_runner(fake_ssh, **runner_kwargs, adopt_since=0) as runner:
        results, exceptions = _multisubmit(runner)
    assert exceptions == {}
    assert results == {0: "100", 1: "101", 2: "102", 3: "104"}

    # SLURM jobs listed with `sacct` and `squeue` over SSH
    listing = [cmd for cmd in fake_ssh.commands if cmd.split()[0] in ("sacct",)]
    assert len(listing) == 1
    # Only the missing batch is submitted again
    sbatch = [cmd for cmd in fake_ssh.commands if cmd.startswith("sbatch")]
    assert len(sbatch) == 1
    assert "par-000003" in sbatch[0]
    # Only its inputs are sent, the files of the adopted jobs are untouched
    assert running_input.read_text() == "in use by the running SLURM job"
    assert len(fake_ssh.sent) == 1


def test_list_existing_slurm_jobs_ssh(tmp_path: Path):
    fake_ssh = FakeSSH()
    runner = _ssh_runner(
        fake_ssh, tmp_path=tmp_path, fractal_job_id=1, resource_id=1
    )
    job_root = runner.root_dir_remote.as_posix()
    fake_ssh.cluster = {
        "7": ["RUNNING", f"{job_root}/1_t/par-000000-slurm-%j.out", ""],
        "8": ["COMPLETED", f"{job_root}/0_t/non_par-slurm-%j.out", ""],
        "9": ["COMPLETED", "/other/0_t/non_par-slurm-%j.out", ""],
    }
    jobs = runner._list_existing_slurm_jobs(since=0)
    assert sorted(
        (job.slurm_job_id, job.state, job.subfolder, job.prefix) for job in jobs
    ) == [
        ("7", "RUNNING", "1_t", "par-000000"),
        ("8", "COMPLETED", "0_t", "non_par"),
    ]
    assert SlurmSSHRunner.supports_resume
