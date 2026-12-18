"""
Detach of `BaseSlurmRunner` (app shutdown with `FRACTAL_SHUTDOWN_MODE=detach`),
without a cluster.
"""

from pathlib import Path

import pytest
from sqlalchemy import select

from fractal_server.app.models.v2 import AccountingRecordSlurm
from fractal_server.app.models.v2 import HistoryUnit
from fractal_server.runner.detach import clear_detach_request
from fractal_server.runner.detach import request_detach
from fractal_server.runner.exceptions import JobDetached
from fractal_server.runner.filenames import DETACH_FILENAME
from fractal_server.runner.filenames import SHUTDOWN_FILENAME
from tests.v2._aux_runner import get_default_slurm_config

from .aux_unit_runner import *  # noqa
from .aux_unit_runner import ZARR_URLS
from .aux_unit_runner import ZARR_URLS_AND_PARAMETER
from .aux_unit_runner import get_dummy_task_files
from .test_slurm_adopt import FakeSlurmRunner
from .test_slurm_adopt import _runner_kwargs


class RunningSlurmRunner(FakeSlurmRunner):
    """
    SLURM jobs keep running until cancelled. At the first poll, the app shuts
    down: write `trigger_filename` (a detach or a shutdown file).
    """

    def __init__(self, *, trigger_filename: str, **kwargs):
        self.trigger_filename = trigger_filename
        self.scancelled = []
        super().__init__(**kwargs)

    def run_squeue(self, *, job_ids: list[str]) -> str:
        if self.scancelled:
            return ""
        (self.root_dir_local / self.trigger_filename).touch()
        return "\n".join(f"{job_id} RUNNING" for job_id in job_ids)

    def scancel_jobs(self) -> list[str]:
        self.scancelled.extend(self.job_ids)
        return self.job_ids

    def _fetch_artifacts(self, finished_slurm_jobs) -> None:
        # Cancelled SLURM jobs produce no output
        if not self.scancelled:
            super()._fetch_artifacts(finished_slurm_jobs)


async def _unit_statuses(db, unit_ids: list[int]) -> list[str]:
    db.expire_all()
    res = await db.execute(
        select(HistoryUnit.status)
        .where(HistoryUnit.id.in_(unit_ids))
        .order_by(HistoryUnit.id)
    )
    return list(res.scalars().all())


async def _recorded_job_ids(db, fractal_job_id: int) -> list[list[int]]:
    res = await db.execute(
        select(AccountingRecordSlurm.slurm_job_ids).where(
            AccountingRecordSlurm.fractal_job_id == fractal_job_id
        )
    )
    return list(res.scalars().all())


async def test_submit_detach(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_submit,
    valid_user_id,
):
    _, history_unit_id, wftask_id = history_mock_for_submit
    job_id = history_run_mock.job_id
    runner_kwargs = await _runner_kwargs(db, tmp_path, job_id)
    with RunningSlurmRunner(
        trigger_filename=DETACH_FILENAME, **runner_kwargs
    ) as runner:
        with pytest.raises(JobDetached):
            runner.submit(
                base_command="true",
                workflow_task_order=0,
                workflow_task_id=wftask_id,
                task_name="fake-task-name",
                parameters=dict(zarr_urls=ZARR_URLS),
                history_unit_id=history_unit_id,
                task_files=get_dummy_task_files(
                    tmp_path, component="0", is_slurm=True
                ),
                config=get_default_slurm_config(),
                task_type="non_parallel",
                user_id=valid_user_id,
            )
    # SLURM job not cancelled, history unit still submitted, job recorded
    assert runner.scancelled == []
    assert runner.jobs.keys() == {"100"}
    assert await _unit_statuses(db, [history_unit_id]) == ["submitted"]
    assert await _recorded_job_ids(db, job_id) == [[100]]


@pytest.mark.parametrize(
    "trigger_filename", [DETACH_FILENAME, SHUTDOWN_FILENAME]
)
async def test_multisubmit_detach_or_shutdown(
    trigger_filename: str,
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_multisubmit,
    valid_user_id,
):
    _, history_unit_ids, wftask_id = history_mock_for_multisubmit
    job_id = history_run_mock.job_id
    runner_kwargs = await _runner_kwargs(db, tmp_path, job_id)

    def _multisubmit(runner: FakeSlurmRunner):
        return runner.multisubmit(
            base_command="true",
            workflow_task_order=0,
            workflow_task_id=wftask_id,
            task_name="fake-task-name",
            list_parameters=ZARR_URLS_AND_PARAMETER,
            history_unit_ids=history_unit_ids,
            list_task_files=[
                get_dummy_task_files(
                    tmp_path,
                    component=str(ind),
                    prefix=f"par-{ind:06d}",
                    is_slurm=True,
                )
                for ind in range(len(ZARR_URLS))
            ],
            task_type="parallel",
            config=get_default_slurm_config(),
            user_id=valid_user_id,
        )

    with RunningSlurmRunner(
        trigger_filename=trigger_filename, **runner_kwargs
    ) as runner:
        if trigger_filename == DETACH_FILENAME:
            with pytest.raises(JobDetached):
                _multisubmit(runner)
        else:
            _multisubmit(runner)

    statuses = await _unit_statuses(db, history_unit_ids)
    if trigger_filename == DETACH_FILENAME:
        assert runner.scancelled == []
        assert statuses == ["submitted"] * len(ZARR_URLS)
    else:
        # Shutdown, as before: cancel SLURM jobs and fail history units
        assert runner.scancelled == ["100", "101", "102", "103"]
        assert statuses == ["failed"] * len(ZARR_URLS)
    assert await _recorded_job_ids(db, job_id) == [[100, 101, 102, 103]]


async def test_detach_before_submission(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_submit,
    valid_user_id,
):
    _, history_unit_id, wftask_id = history_mock_for_submit
    runner_kwargs = await _runner_kwargs(db, tmp_path, history_run_mock.job_id)
    with RunningSlurmRunner(
        trigger_filename=DETACH_FILENAME, **runner_kwargs
    ) as runner:
        runner.detach_file.touch()
        with pytest.raises(JobDetached):
            runner.submit(
                base_command="true",
                workflow_task_order=0,
                workflow_task_id=wftask_id,
                task_name="fake-task-name",
                parameters=dict(zarr_urls=ZARR_URLS),
                history_unit_id=history_unit_id,
                task_files=get_dummy_task_files(
                    tmp_path, component="0", is_slurm=True
                ),
                config=get_default_slurm_config(),
                task_type="non_parallel",
                user_id=valid_user_id,
            )
    assert runner.submitted == []
    assert await _unit_statuses(db, [history_unit_id]) == ["submitted"]


async def test_submit_detach_request(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_submit,
    valid_user_id,
):
    """
    A detach request of the process (from a signal or the lifespan) works as
    the detach file.
    """

    class RequestingRunner(RunningSlurmRunner):
        def run_squeue(self, *, job_ids: list[str]) -> str:
            request_detach()
            return "\n".join(f"{job_id} RUNNING" for job_id in job_ids)

    _, history_unit_id, wftask_id = history_mock_for_submit
    runner_kwargs = await _runner_kwargs(db, tmp_path, history_run_mock.job_id)
    try:
        with RequestingRunner(trigger_filename="", **runner_kwargs) as runner:
            with pytest.raises(JobDetached):
                runner.submit(
                    base_command="true",
                    workflow_task_order=0,
                    workflow_task_id=wftask_id,
                    task_name="fake-task-name",
                    parameters=dict(zarr_urls=ZARR_URLS),
                    history_unit_id=history_unit_id,
                    task_files=get_dummy_task_files(
                        tmp_path, component="0", is_slurm=True
                    ),
                    config=get_default_slurm_config(),
                    task_type="non_parallel",
                    user_id=valid_user_id,
                )
    finally:
        clear_detach_request()
    assert runner.scancelled == []
    assert not runner.detach_file.exists()
    assert await _unit_statuses(db, [history_unit_id]) == ["submitted"]


class BrokenWhileDetachingRunner(RunningSlurmRunner):
    """
    At the first poll the app shuts down (detach request), and SLURM jobs
    look finished, but fetching their outputs fails (e.g. SSH connections
    closed by the shutdown).
    """

    def run_squeue(self, *, job_ids: list[str]) -> str:
        request_detach()
        return ""

    def _fetch_artifacts(self, finished_slurm_jobs) -> None:
        raise RuntimeError("SSH connection closed")


async def test_error_while_detaching_submit(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_submit,
    valid_user_id,
):
    """
    An error after a detach request is a detach, not a failure.
    """
    _, unit_id, wftask_id = history_mock_for_submit
    runner_kwargs = await _runner_kwargs(db, tmp_path, history_run_mock.job_id)
    try:
        with BrokenWhileDetachingRunner(
            trigger_filename="", **runner_kwargs
        ) as runner:
            with pytest.raises(JobDetached):
                runner.submit(
                    base_command="true",
                    workflow_task_order=0,
                    workflow_task_id=wftask_id,
                    task_name="fake-task-name",
                    parameters=dict(zarr_urls=ZARR_URLS),
                    history_unit_id=unit_id,
                    task_files=get_dummy_task_files(
                        tmp_path, component="0", is_slurm=True
                    ),
                    config=get_default_slurm_config(),
                    task_type="non_parallel",
                    user_id=valid_user_id,
                )
    finally:
        clear_detach_request()
    assert runner.scancelled == []
    assert await _unit_statuses(db, [unit_id]) == ["submitted"]


async def test_error_while_detaching_multisubmit(
    tmp_path: Path,
    db,
    history_run_mock,
    history_mock_for_multisubmit,
    valid_user_id,
):
    """
    An error after a detach request is a detach, not a failure.
    """
    _, unit_ids, wftask_id = history_mock_for_multisubmit
    runner_kwargs = await _runner_kwargs(db, tmp_path, history_run_mock.job_id)
    try:
        with BrokenWhileDetachingRunner(
            trigger_filename="", **runner_kwargs
        ) as runner:
            with pytest.raises(JobDetached):
                runner.multisubmit(
                    base_command="true",
                    workflow_task_order=0,
                    workflow_task_id=wftask_id,
                    task_name="fake-task-name",
                    list_parameters=ZARR_URLS_AND_PARAMETER,
                    history_unit_ids=unit_ids,
                    list_task_files=[
                        get_dummy_task_files(
                            tmp_path,
                            component=str(ind),
                            prefix=f"par-{ind:06d}",
                            is_slurm=True,
                        )
                        for ind in range(len(ZARR_URLS))
                    ],
                    task_type="parallel",
                    config=get_default_slurm_config(),
                    user_id=valid_user_id,
                )
    finally:
        clear_detach_request()
    assert runner.scancelled == []
    assert await _unit_statuses(db, unit_ids) == ["submitted"] * len(unit_ids)
