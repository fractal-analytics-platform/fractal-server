"""
Adoption of existing SLURM jobs by `BaseSlurmRunner` (resume), without a
cluster.
"""

import json
import sys
from pathlib import Path

import pytest
from sqlalchemy import delete
from sqlalchemy import select

from fractal_server.app.models.v2 import AccountingRecordSlurm
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2 import ProjectV2
from fractal_server.runner.exceptions import JobExecutionError
from fractal_server.runner.executors.slurm_common.base_slurm_runner import (
    BaseSlurmRunner,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    ExistingSlurmJob,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    parse_stdout_path,
)
from fractal_server.runner.executors.slurm_common.slurm_job_task_models import (  # noqa
    SlurmJob,
)
from tests.v2._aux_runner import get_default_slurm_config

from .aux_unit_runner import *  # noqa
from .aux_unit_runner import ZARR_URLS
from .aux_unit_runner import ZARR_URLS_AND_PARAMETER
from .aux_unit_runner import get_dummy_task_files

SUBFOLDER = "1_task"


class FakeSlurmRunner(BaseSlurmRunner):
    """
    `BaseSlurmRunner` without a cluster: submitted SLURM jobs get IDs from
    `first_id` on, and are finished at the first poll.
    """

    def __init__(
        self,
        *,
        tmp_path: Path,
        existing_jobs: list[ExistingSlurmJob] | None = None,
        first_id: int = 100,
        adopt_since: int | None = None,
        fractal_job_id: int = 1,
        resource_id: int = 1,
    ):
        self.existing_jobs = existing_jobs or []
        self.next_id = first_id
        self.submitted = []
        super().__init__(
            root_dir_local=tmp_path / "server",
            root_dir_remote=tmp_path / "user",
            slurm_runner_type="sudo",
            python_worker_interpreter=sys.executable,
            poll_interval=0,
            user_cache_dir=(tmp_path / "cache").as_posix(),
            fractal_job_id=fractal_job_id,
            resource_id=resource_id,
            adopt_since=adopt_since,
        )

    def _mkdir_local_folder(self, folder: str) -> None:
        Path(folder).mkdir(parents=True)

    def _mkdir_remote_folder(self, folder: str) -> None:
        Path(folder).mkdir(parents=True, exist_ok=True)

    def _list_existing_slurm_jobs(
        self, *, since: int
    ) -> list[ExistingSlurmJob]:
        return self.existing_jobs

    def _submit_single_sbatch(
        self, *, submit_command: str, slurm_job: SlurmJob
    ) -> None:
        slurm_job.slurm_job_id = str(self.next_id)
        self.next_id += 1
        self.submitted.append(slurm_job.prefix)
        self.jobs[slurm_job.slurm_job_id] = slurm_job

    def run_squeue(self, *, job_ids: list[str]) -> str:
        # Jobs missing from the output count as finished
        return ""

    def _fetch_artifacts(self, finished_slurm_jobs: list[SlurmJob]) -> None:
        for slurm_job in finished_slurm_jobs:
            for task in slurm_job.tasks:
                Path(task.output_file_local).write_text(
                    json.dumps([True, slurm_job.slurm_job_id])
                )


def _slurm_job(tmp_path: Path, prefix: str) -> SlurmJob:
    return SlurmJob(
        prefix=prefix,
        workdir_local=tmp_path / "server" / SUBFOLDER,
        workdir_remote=tmp_path / "user" / SUBFOLDER,
        tasks=[],
    )


def _write_script(tmp_path: Path, prefix: str, script: str) -> None:
    path = Path(_slurm_job(tmp_path, prefix).slurm_submission_script_local)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(script)


def _existing(job_id: str, state: str, prefix: str) -> ExistingSlurmJob:
    return ExistingSlurmJob(
        slurm_job_id=job_id, state=state, subfolder=SUBFOLDER, prefix=prefix
    )


async def _accounting_records(db, fractal_job_id: int) -> list[list[int]]:
    res = await db.execute(
        select(AccountingRecordSlurm.slurm_job_ids)
        .where(AccountingRecordSlurm.fractal_job_id == fractal_job_id)
        .order_by(AccountingRecordSlurm.id)
    )
    return list(res.scalars().all())


async def _runner_kwargs(db, tmp_path: Path, job_id: int) -> dict:
    job = await db.get(JobV2, job_id)
    project = await db.get(ProjectV2, job.project_id)
    return dict(
        tmp_path=tmp_path,
        fractal_job_id=job_id,
        resource_id=project.resource_id,
    )


@pytest.mark.parametrize(
    "stdout,expected",
    [
        ("/job/1_task/par-000000-slurm-%j.out", ("1_task", "par-000000")),
        ("/job/1_task/non_par-slurm-%j.out", ("1_task", "non_par")),
        (None, None),
        ("/other/1_task/non_par-slurm-%j.out", None),
        ("/job/1_task/non_par-slurm-123.out", None),
        ("/job/non_par-slurm-%j.out", None),
        ("/job/1_task/sub/non_par-slurm-%j.out", None),
    ],
)
def test_parse_stdout_path(stdout, expected):
    assert parse_stdout_path(stdout, "/job/") == expected


def test_adopt(tmp_path: Path, db):
    # Scripts of the interrupted run
    _write_script(tmp_path, "same", "script")
    _write_script(tmp_path, "changed", "old script")
    existing_jobs = [
        # Two jobs for the same batch: the latest one is adopted
        _existing("3", "RUNNING", "same"),
        _existing("2", "COMPLETED", "same"),
        _existing("4", "RUNNING", "changed"),
        # Local script missing (local job folder removed)
        _existing("5", "RUNNING", "no-script"),
        # Another task
        ExistingSlurmJob(
            slurm_job_id="7",
            state="RUNNING",
            subfolder="0_other",
            prefix="same",
        ),
    ]
    with FakeSlurmRunner(
        tmp_path=tmp_path, existing_jobs=existing_jobs, adopt_since=0
    ) as runner:
        runner._load_existing_jobs()
        # Loaded only once
        runner.existing_jobs = []
        runner._load_existing_jobs()
        assert len(runner._existing_jobs) == 4

        # Scripts of the resumed run
        _write_script(tmp_path, "same", "script")
        _write_script(tmp_path, "changed", "new script")

        slurm_job = _slurm_job(tmp_path, "same")
        assert runner._adopt(slurm_job)
        assert slurm_job.slurm_job_id == "3"
        assert runner.jobs == {"3": slurm_job}
        # Adopted only once
        assert not runner._adopt(_slurm_job(tmp_path, "same"))

        with pytest.raises(JobExecutionError, match="missing or different"):
            runner._adopt(_slurm_job(tmp_path, "changed"))
        _write_script(tmp_path, "no-script", "script")
        with pytest.raises(JobExecutionError, match="missing or different"):
            runner._adopt(_slurm_job(tmp_path, "no-script"))

        assert not runner._adopt(_slurm_job(tmp_path, "no-existing-job"))


def test_no_adopt(tmp_path: Path):
    with FakeSlurmRunner(
        tmp_path=tmp_path, existing_jobs=[_existing("1", "RUNNING", "same")]
    ) as runner:
        runner._load_existing_jobs()
        assert runner._existing_jobs is None
        assert not runner._adopt(_slurm_job(tmp_path, "same"))


async def test_submit_adopt(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_submit,
    valid_user_id,
):
    _, history_unit_id, wftask_id = history_mock_for_submit
    job_id = history_run_mock.job_id
    runner_kwargs = await _runner_kwargs(db, tmp_path, job_id)
    task_files = get_dummy_task_files(
        tmp_path, component="0", prefix="non_par", is_slurm=True
    )

    def _submit(runner: FakeSlurmRunner):
        return runner.submit(
            base_command="true",
            workflow_task_order=0,
            workflow_task_id=wftask_id,
            task_name="fake-task-name",
            parameters=dict(zarr_urls=ZARR_URLS),
            history_unit_id=history_unit_id,
            task_files=task_files,
            config=get_default_slurm_config(),
            task_type="non_parallel",
            user_id=valid_user_id,
        )

    # Interrupted run
    with FakeSlurmRunner(**runner_kwargs) as runner:
        _submit(runner)

    # Resume
    existing_job = ExistingSlurmJob(
        slurm_job_id="100",
        state="COMPLETED",
        subfolder=task_files.wftask_subfolder_local.name,
        prefix="non_par",
    )
    with FakeSlurmRunner(
        **runner_kwargs,
        existing_jobs=[existing_job],
        first_id=200,
        adopt_since=0,
    ) as runner:
        result, exception = _submit(runner)
    assert exception is None
    assert result == "100"
    assert runner.submitted == []
    assert await _accounting_records(db, job_id) == [[100], []]


@pytest.mark.parametrize("record_written", [True, False])
async def test_multisubmit_adopt(
    record_written: bool,
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_multisubmit,
    valid_user_id,
):
    _, history_unit_ids, wftask_id = history_mock_for_multisubmit
    job_id = history_run_mock.job_id
    runner_kwargs = await _runner_kwargs(db, tmp_path, job_id)
    list_task_files = [
        get_dummy_task_files(
            tmp_path,
            component=str(ind),
            prefix=f"par-{ind:06d}",
            is_slurm=True,
        )
        for ind in range(len(ZARR_URLS))
    ]
    subfolder = list_task_files[0].wftask_subfolder_local.name

    def _multisubmit(runner: FakeSlurmRunner):
        return runner.multisubmit(
            base_command="true",
            workflow_task_order=0,
            workflow_task_id=wftask_id,
            task_name="fake-task-name",
            list_parameters=ZARR_URLS_AND_PARAMETER,
            list_task_files=list_task_files,
            task_type="parallel",
            history_unit_ids=history_unit_ids,
            config=get_default_slurm_config(),
            user_id=valid_user_id,
        )

    # Interrupted run, one batch per image
    with FakeSlurmRunner(**runner_kwargs) as runner:
        _multisubmit(runner)
    assert await _accounting_records(db, job_id) == [[100, 101, 102, 103]]
    if not record_written:
        # As for a crash while submitting, before the record is written
        await db.execute(delete(AccountingRecordSlurm))
        await db.commit()

    # Resume: the first two batches still exist on the cluster
    existing_jobs = [
        ExistingSlurmJob(
            slurm_job_id=str(100 + ind),
            state=state,
            subfolder=subfolder,
            prefix=f"par-{ind:06d}",
        )
        for ind, state in enumerate(["COMPLETED", "RUNNING"])
    ]
    with FakeSlurmRunner(
        **runner_kwargs,
        existing_jobs=existing_jobs,
        first_id=200,
        adopt_since=0,
    ) as runner:
        results, exceptions = _multisubmit(runner)
    assert exceptions == {}
    assert results == {0: "100", 1: "101", 2: "200", 3: "201"}
    assert runner.submitted == ["par-000002", "par-000003"]
    # Each SLURM job is recorded exactly once
    expected_record = [200, 201] if record_written else [100, 101, 200, 201]
    records = await _accounting_records(db, job_id)
    assert records[-1] == expected_record


def test_write_text_atomically(tmp_path: Path):
    from fractal_server.runner.executors.slurm_common.base_slurm_runner import (  # noqa: E501
        write_text_atomically,
    )

    path = tmp_path / "input.json"
    write_text_atomically(path.as_posix(), "old")
    assert path.read_text() == "old"
    mode = path.stat().st_mode
    # A reader of the old file (e.g. the SLURM job of an adopted batch)
    # still reads all of it
    with path.open() as reader:
        write_text_atomically(path.as_posix(), "new")
        assert reader.read() == "old"
    assert path.read_text() == "new"
    assert path.stat().st_mode == mode
    assert [p.name for p in tmp_path.iterdir()] == ["input.json"]
