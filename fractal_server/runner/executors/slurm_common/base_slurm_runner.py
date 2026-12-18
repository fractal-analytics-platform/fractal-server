import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any
from typing import Literal
from typing import Self

from pydantic import BaseModel
from pydantic import ConfigDict
from sqlalchemy import select

from fractal_server import __VERSION__
from fractal_server.app.db import get_sync_db
from fractal_server.app.models.v2 import AccountingRecordSlurm
from fractal_server.app.schemas.v2 import HistoryUnitStatus
from fractal_server.app.schemas.v2 import TaskType
from fractal_server.logger import set_logger
from fractal_server.runner.config import JobRunnerConfigSLURM
from fractal_server.runner.detach import is_detach_requested
from fractal_server.runner.exceptions import JobDetached
from fractal_server.runner.exceptions import JobExecutionError
from fractal_server.runner.exceptions import TaskExecutionError
from fractal_server.runner.executors.base_runner import BaseRunner
from fractal_server.runner.executors.base_runner import MultisubmitTaskType
from fractal_server.runner.executors.base_runner import SubmitTaskType
from fractal_server.runner.executors.slurm_common.slurm_job_task_models import (
    SlurmJob,
)
from fractal_server.runner.executors.slurm_common.slurm_job_task_models import (
    SlurmTask,
)
from fractal_server.runner.filenames import DETACH_FILENAME
from fractal_server.runner.filenames import SHUTDOWN_FILENAME
from fractal_server.runner.task_files import TaskFiles
from fractal_server.runner.v2.db_tools import bulk_update_status_of_history_unit
from fractal_server.runner.v2.db_tools import update_history_unit_no_commit
from fractal_server.types import JSONType

from ._batching import _verify_batch_sizes
from ._job_states import STATES_FINISHED
from .existing_slurm_jobs import ExistingSlurmJob
from .slurm_config import SlurmConfig

SHUTDOWN_ERROR_MESSAGE = "Failed due to job-execution shutdown."
SHUTDOWN_EXCEPTION = JobExecutionError(SHUTDOWN_ERROR_MESSAGE)
STDERR_IGNORE_PATTERNS = [
    "step creation temporarily disabled, retrying",
    "step creation still disabled, retrying",
    "srun: step created for stepid=",
    "srun: warning: can't run 1 processes on ",
]


def ignore_stderr_line(line: str) -> bool:
    """
    Whether to ignore a SLURM-job stderr line, based on
    `STDERR_EXCLUDE_PATTERNS`.

    The goal is not to flag some stderr files as relevant `executor_error_log`
    if they only include lines matching a given set of patterns to ignore. See
    https://github.com/fractal-analytics-platform/fractal-server/issues/2835

    Args:
        line: The line to be considered.
    """
    line_lower = line.lower()
    for pattern in STDERR_IGNORE_PATTERNS:
        if pattern in line_lower:
            return True
    return False


logger = set_logger(__name__)


class RemoteInputData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    python_version: tuple[int, int, int]
    fractal_server_version: str
    full_command: str

    metadiff_file_remote: str
    log_file_remote: str

    user_cache_dir: str


def write_text_atomically(path: str, text: str) -> None:
    """
    Write a file so that readers see either its old or its new content
    (same permissions as `open(path, "w")`).
    """
    tmp_path = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
    try:
        with open(tmp_path, "w") as f:
            f.write(text)
        os.replace(tmp_path, path)
    finally:
        Path(tmp_path).unlink(missing_ok=True)


def create_accounting_record_slurm(
    *,
    user_id: int,
    slurm_job_ids: list[int],
    fractal_job_id: int,
    resource_id: int,
) -> None:
    with next(get_sync_db()) as db:
        db.add(
            AccountingRecordSlurm(
                user_id=user_id,
                slurm_job_ids=slurm_job_ids,
                fractal_job_id=fractal_job_id,
                resource_id=resource_id,
            )
        )
        db.commit()


class BaseSlurmRunner(BaseRunner):
    """
    Base class for SLURM runners.

    With `adopt_since` set (resume of an interrupted Fractal job), a batch
    whose SLURM job already exists is adopted instead of submitted again, see
    `_adopt`.

    On a detach request of the process (app shutdown with
    `FRACTAL_SHUTDOWN_MODE=detach`) or a detach file in the job folder, the
    runner raises `JobDetached` and leaves its SLURM jobs running, see
    `_raise_if_detached`.
    """

    shutdown_file: Path
    detach_file: Path
    common_script_lines: list[str]
    user_cache_dir: str
    root_dir_local: Path
    root_dir_remote: Path
    poll_interval: int
    poll_interval_internal: float
    jobs: dict[str, SlurmJob]
    python_worker_interpreter: str
    slurm_runner_type: Literal["ssh", "sudo"]
    slurm_account: str | None = None
    shared_config: JobRunnerConfigSLURM
    adopt_since: int | None = None
    # By `(subfolder, prefix)`, with the script each job was submitted with
    _existing_jobs: (
        dict[tuple[str, str], tuple[ExistingSlurmJob, str | None]] | None
    ) = None
    # SLURM jobs already in `AccountingRecordSlurm` for this Fractal job
    _recorded_job_ids: set[str]

    def __init__(
        self,
        *,
        root_dir_local: Path,
        root_dir_remote: Path,
        slurm_runner_type: Literal["ssh", "sudo"],
        python_worker_interpreter: str,
        poll_interval: int,
        common_script_lines: list[str] | None = None,
        user_cache_dir: str,
        slurm_account: str | None = None,
        fractal_job_id: int,
        resource_id: int,
        adopt_since: int | None = None,
    ) -> None:
        self.slurm_runner_type = slurm_runner_type
        self.root_dir_local = root_dir_local
        self.root_dir_remote = root_dir_remote
        self.common_script_lines = common_script_lines or []
        self._check_slurm_account()
        self.user_cache_dir = user_cache_dir
        self.python_worker_interpreter = python_worker_interpreter
        self.slurm_account = slurm_account
        self.fractal_job_id = fractal_job_id
        self.resource_id = resource_id
        self.adopt_since = adopt_since
        self._recorded_job_ids = set()

        self.poll_interval = poll_interval
        self.poll_interval_internal = self.poll_interval / 10.0

        self.check_fractal_server_versions()

        # Create job folders. Note that the local one may or may not exist
        # depending on whether it is a test or an actual run
        try:
            if not self.root_dir_local.is_dir():
                self._mkdir_local_folder(self.root_dir_local.as_posix())
            self._mkdir_remote_folder(self.root_dir_remote.as_posix())
        except Exception as e:
            error_msg = (
                f"Could not mkdir {self.root_dir_local.as_posix()} or "
                f"{self.root_dir_remote.as_posix()}. "
                f"Original error: {str(e)}."
            )
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        self.shutdown_file = self.root_dir_local / SHUTDOWN_FILENAME
        self.detach_file = self.root_dir_local / DETACH_FILENAME
        self.jobs = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(self: Self, exc_type, exc_val, exc_tb) -> bool:
        return False

    def _run_local_cmd(self: Self, cmd: str) -> str:
        raise NotImplementedError("Implement in child class.")

    def _run_remote_cmd(self: Self, cmd: str) -> str:
        raise NotImplementedError("Implement in child class.")

    def run_squeue(self: Self, *, job_ids: list[str]) -> str:
        raise NotImplementedError("Implement in child class.")

    def _is_squeue_error_recoverable(
        self: Self, exception: BaseException
    ) -> bool:
        """
        Determine whether a `squeue` error is considered recoverable.

        A _recoverable_ error is one which will disappear after some time,
        without any specific action from the `fractal-server` side.

        Note: if this function returns `True` for an error that does not
        actually recover, this leads to an infinite loop  where
        `fractal-server` keeps polling `squeue` information forever.

        More info at
        https://github.com/fractal-analytics-platform/fractal-server/issues/2682

        Args:
            exception: The exception raised by `self.run_squeue`.
        Returns:
            Whether the error is considered recoverable.
        """
        str_exception = str(exception)
        if (
            "slurm_load_jobs" in str_exception
            and "Socket timed out on send/recv operation" in str_exception
        ):
            return True
        else:
            return False

    def _get_finished_jobs(self: Self, job_ids: list[str]) -> set[str]:
        #  If there is no Slurm job to check, return right away
        if not job_ids:
            return set()

        try:
            stdout = self.run_squeue(job_ids=job_ids)
            slurm_statuses = {
                out.split()[0]: out.split()[1] for out in stdout.splitlines()
            }
        except Exception as e:
            logger.warning(
                "[_get_finished_jobs] `squeue` failed, "
                "retry with individual job IDs. "
                f"Original error: {str(e)}."
            )
            slurm_statuses = dict()
            for job_id in job_ids:
                try:
                    stdout = self.run_squeue(job_ids=[job_id])
                    slurm_statuses.update(
                        {stdout.split()[0]: stdout.split()[1]}
                    )
                except Exception as e:
                    msg = (
                        f"[_get_finished_jobs] `squeue` failed for {job_id=}. "
                        f"Original error: {str(e)}."
                    )
                    logger.warning(msg)
                    if self._is_squeue_error_recoverable(e):
                        logger.warning(
                            "[_get_finished_jobs] Recoverable `squeue` "
                            f"error - mark {job_id=} as FRACTAL_UNDEFINED and"
                            " retry later."
                        )
                        slurm_statuses.update(
                            {str(job_id): "FRACTAL_UNDEFINED"}
                        )
                    else:
                        logger.warning(
                            "[_get_finished_jobs] Non-recoverable `squeue`"
                            f"error - mark {job_id=} as completed."
                        )
                        slurm_statuses.update({str(job_id): "COMPLETED"})

        # If a job is not in `squeue` output, mark it as completed.
        finished_jobs = {
            job_id
            for job_id in job_ids
            if slurm_statuses.get(job_id, "COMPLETED") in STATES_FINISHED
        }
        return finished_jobs

    def _mkdir_local_folder(self: Self, folder: str) -> None:
        raise NotImplementedError("Implement in child class.")

    def _mkdir_remote_folder(self: Self, folder: str) -> None:
        raise NotImplementedError("Implement in child class.")

    def _enrich_slurm_config(
        self,
        slurm_config: SlurmConfig,
    ) -> SlurmConfig:
        """
        Return an enriched `SlurmConfig` object

        Include `self.account` and `self.common_script_lines` into a
        `SlurmConfig` object. Extracting this logic into an independent
        class method is useful to fix issue #2659 (which was due to
        performing this same operation multiple times rather than once).

        Args:
            slurm_config: The original `SlurmConfig` object.

        Returns:
            A new, up-to-date, `SlurmConfig` object.
        """

        new_slurm_config = slurm_config.model_copy(deep=True)

        # Include SLURM account in `slurm_config`.
        if self.slurm_account is not None:
            new_slurm_config.account = self.slurm_account

        # Include common_script_lines in extra_lines
        if len(self.common_script_lines) > 0:
            logger.debug(
                f"Add {self.common_script_lines} to "
                f"{new_slurm_config.extra_lines=}."
            )
            current_extra_lines = new_slurm_config.extra_lines
            new_slurm_config.extra_lines = (
                current_extra_lines + self.common_script_lines
            )

        return new_slurm_config

    def _prepare_single_slurm_job(
        self,
        *,
        base_command: str,
        slurm_job: SlurmJob,
        slurm_config: SlurmConfig,
    ) -> str:
        """
        Prepare submission script locally.

        Args:
            base_command: Base of task executable command.
            slurm_job: `SlurmJob` object
            slurm_config: Configuration for SLURM job

        Returns:
            Command to submit the SLURM job.
        """
        logger.debug("[_prepare_single_slurm_job] START")

        for task in slurm_job.tasks:
            # Write input file
            if self.slurm_runner_type == "ssh":
                args_file_remote = task.task_files.args_file_remote
            else:
                args_file_remote = task.task_files.args_file_local
            metadiff_file_remote = task.task_files.metadiff_file_remote
            full_command = (
                f"{base_command} "
                f"--args-json {args_file_remote} "
                f"--out-json {metadiff_file_remote}"
            )

            input_data = RemoteInputData(
                full_command=full_command,
                python_version=sys.version_info[:3],
                fractal_server_version=__VERSION__,
                metadiff_file_remote=task.task_files.metadiff_file_remote,
                log_file_remote=task.task_files.log_file_remote,
                user_cache_dir=self.user_cache_dir,
            )

            # Atomic, since the SLURM job of an adopted batch may read them
            # (`slurm_sudo`) while they are written again
            write_text_atomically(
                task.input_file_local,
                json.dumps(input_data.model_dump(), indent=2),
            )
            write_text_atomically(
                task.task_files.args_file_local,
                json.dumps(task.parameters, indent=2),
            )

            logger.debug(
                f"[_prepare_single_slurm_job] Written {task.input_file_local=}"
            )

        # Prepare commands to be included in SLURM submission script
        cmdlines = []
        for task in slurm_job.tasks:
            if self.slurm_runner_type == "ssh":
                input_file = task.input_file_remote
            else:
                input_file = task.input_file_local
            output_file = task.output_file_remote
            cmdlines.append(
                f"{self.python_worker_interpreter}"
                " -m fractal_server.runner."
                "executors.slurm_common.remote "
                f"--input-file {input_file} "
                f"--output-file {output_file}"
            )

        # Set ntasks
        num_tasks_max_running = slurm_config.parallel_tasks_per_job
        ntasks = min(len(cmdlines), num_tasks_max_running)
        slurm_config.parallel_tasks_per_job = ntasks

        # Prepare SLURM preamble based on SlurmConfig object
        script_lines = slurm_config.to_sbatch_preamble(
            remote_export_dir=self.user_cache_dir,
            use_mem_per_cpu=slurm_config.use_mem_per_cpu,
        )

        # Extend SLURM preamble with variable which are not in SlurmConfig, and
        # fix their order
        script_lines.extend(
            [
                f"#SBATCH --err={slurm_job.slurm_stderr_remote}",
                f"#SBATCH --out={slurm_job.slurm_stdout_remote}",
                f"#SBATCH -D {slurm_job.workdir_remote}",
            ]
        )
        script_lines = slurm_config.sort_script_lines(script_lines)
        logger.debug(f"[_prepare_single_slurm_job] {script_lines=}")

        # Always print output of `uname -n` and `pwd`
        script_lines.append('\necho "Hostname: $(uname -n)"')
        script_lines.append('echo "Current directory: $(pwd)"')
        script_lines.append('echo "Start time: $(date +"%Y-%m-%dT%H:%M:%S%z")"')

        # Complete script preamble
        script_lines.append("\n")

        # Include command lines
        for cmd in cmdlines:
            if slurm_config.use_mem_per_cpu:
                mem_specific = f"--mem-per-cpu={slurm_config.mem_per_cpu_MB}MB"
            else:
                mem_specific = f"--mem={slurm_config.mem_per_task_MB}MB"
            script_lines.append(
                "srun --ntasks=1 --cpus-per-task=$SLURM_CPUS_PER_TASK "
                f"{mem_specific} "
                f"{cmd} &"
            )
        script_lines.append("wait\n\n")
        script_lines.append('echo "End time:   $(date +"%Y-%m-%dT%H:%M:%S%z")"')
        script = "\n".join(script_lines)

        # Write submission script
        with open(slurm_job.slurm_submission_script_local, "w") as f:
            f.write(script)
        logger.debug(
            "[_prepare_single_slurm_job] Written "
            f"{slurm_job.slurm_submission_script_local=}"
        )

        if self.slurm_runner_type == "ssh":
            submit_command = (
                f"sbatch --parsable {slurm_job.slurm_submission_script_remote}"
            )
            if slurm_config.pre_submission_cmd is not None:
                with open(slurm_job.slurm_submission_wrapper_local, "w") as f:
                    f.write(
                        "#!/bin/bash\n"
                        "set -e\n"
                        f"{slurm_config.pre_submission_cmd}\n"
                        f"{submit_command}\n"
                    )
                logger.debug(
                    "[_prepare_single_slurm_job] Written "
                    f"{slurm_job.slurm_submission_wrapper_local=}"
                )
                submit_command = (
                    f"bash {slurm_job.slurm_submission_wrapper_remote}"
                )
        else:
            submit_command = (
                f"sbatch --parsable {slurm_job.slurm_submission_script_local}"
            )
        logger.debug("[_prepare_single_slurm_job] END")
        return submit_command

    def _send_many_job_inputs(
        self,
        *,
        workdir_local: Path,
        workdir_remote: Path,
        slurm_jobs: list[SlurmJob] | None = None,
    ) -> None:
        """
        Placeholder method.

        `slurm_jobs` are the SLURM jobs about to be submitted (adopted jobs
        are not included).

        This method is intentionally left unimplemented in the base class.
        Subclasses must override it to provide the logic for transferring
        input data.
        """
        pass

    def _submit_single_sbatch(
        self,
        *,
        submit_command: str,
        slurm_job: SlurmJob,
    ) -> None:
        """
        Run `sbatch` and add the `slurm_job` to `self.jobs`.

        Args:
            submit_command:
                The SLURM submission command prepared in
                `self._prepare_single_slurm_job`.
            slurm_job: The `SlurmJob` object.
        """

        logger.debug("[_submit_single_sbatch] START")

        # Submit SLURM job and retrieve job ID
        logger.debug(f"[_submit_single_sbatch] Now run {submit_command=}")
        sbatch_stdout = self._run_remote_cmd(submit_command)
        logger.info(f"[_submit_single_sbatch] {sbatch_stdout=}")
        submitted_job_id = int(sbatch_stdout.strip().splitlines()[-1])
        slurm_job.slurm_job_id = str(submitted_job_id)
        # Add job to self.jobs
        self.jobs[slurm_job.slurm_job_id] = slurm_job
        logger.debug(
            "[_submit_single_sbatch] Added "
            f"{slurm_job.slurm_job_id} to self.jobs."
        )
        logger.debug("[_submit_single_sbatch] END")

    def _list_existing_slurm_jobs(
        self, *, since: int
    ) -> list[ExistingSlurmJob]:
        """
        List the SLURM jobs of this Fractal job (stdout path under
        `self.root_dir_remote`) started after `since`, finished or not.

        Args:
            since: Unix timestamp.
        """
        raise NotImplementedError("Implement in child class.")

    def _load_existing_jobs(self) -> None:
        """
        If `adopt_since` is set, find the existing SLURM jobs and the script
        each one was submitted with, once, before the first submission (which
        overwrites the scripts). Also read which SLURM jobs the interrupted run
        already recorded in `AccountingRecordSlurm`.
        """
        if self.adopt_since is None or self._existing_jobs is not None:
            return
        found = self._list_existing_slurm_jobs(since=self.adopt_since)
        self._existing_jobs = {}
        # By job ID, so that the latest job of a batch wins
        for job in sorted(found, key=lambda job: int(job.slurm_job_id)):
            script_path = (
                self.root_dir_local
                / job.subfolder
                / f"{job.prefix}-slurm-submit.sh"
            )
            script = script_path.read_text() if script_path.exists() else None
            self._existing_jobs[(job.subfolder, job.prefix)] = (job, script)
        # Not all adopted jobs are recorded: the run may crash while submitting
        with next(get_sync_db()) as db:
            recorded = db.execute(
                select(AccountingRecordSlurm.slurm_job_ids).where(
                    AccountingRecordSlurm.fractal_job_id == self.fractal_job_id
                )
            ).scalars()
            self._recorded_job_ids = {
                str(job_id) for job_ids in recorded for job_id in job_ids or []
            }
        logger.info(
            f"[_load_existing_jobs] Found {len(self._existing_jobs)} "
            "existing SLURM jobs."
        )

    def _adopt(self, slurm_job: SlurmJob) -> bool:
        """
        Take over the existing SLURM job of the same batch (same subfolder and
        prefix), if it was submitted with the same script.

        NOTE: Must run after `_prepare_single_slurm_job` wrote the script of
        `slurm_job`.

        Returns:
            Whether the existing job was adopted; if not, submit `slurm_job`.

        Raises:
            JobExecutionError:
                If the existing job was submitted with a different script, or
                its script is missing (only if the local job folder was
                removed) the job may behave differently, so it is neither
                adopted nor submitted again.
        """
        if self._existing_jobs is None:
            return False
        existing = self._existing_jobs.pop(
            (slurm_job.workdir_remote.name, slurm_job.prefix), None
        )
        if existing is None:
            return False
        existing_job, previous_script = existing
        script = Path(slurm_job.slurm_submission_script_local).read_text()
        if script != previous_script:
            raise JobExecutionError(
                f"SLURM job {existing_job.slurm_job_id} cannot be adopted: "
                "its submission script is missing or different."
            )
        logger.info(
            f"[_adopt] Adopt SLURM job {existing_job.slurm_job_id} "
            f"({existing_job.state})."
        )
        slurm_job.slurm_job_id = existing_job.slurm_job_id
        self.jobs[slurm_job.slurm_job_id] = slurm_job
        return True

    def _fetch_artifacts(
        self,
        finished_slurm_jobs: list[SlurmJob],
    ) -> None:
        raise NotImplementedError("Implement in child class.")

    def _check_slurm_account(self) -> None:
        """
        Check that SLURM account is not set here in `common_script_lines`.
        """
        try:
            invalid_line = next(
                line
                for line in self.common_script_lines
                if line.startswith("#SBATCH --account=")
            )
            raise RuntimeError(
                "Invalid line in `common_script_lines`: "
                f"'{invalid_line}'.\n"
                "SLURM account must be set via the request body of the "
                "apply-workflow endpoint, or by modifying the user properties."
            )
        except StopIteration:
            pass

    def _postprocess_single_task(
        self,
        *,
        task: SlurmTask,
        was_job_scancelled: bool = False,
    ) -> tuple[JSONType, Exception | None]:
        """
        Postprocess the output of a single completed Slurm task.

        Returns:
            A tuple with the following elements:

            - result:
                The task result, if the task completed successfully, read
                from the task output file.
                If the task failed, or if postprocessing itself failed, this is
                `None`.

            - exception:
                If the task failed in a controlled way, this is a
                `TaskExecutionError` wrapping the traceback produced by the
                task.
                If postprocessing failed or if job was scancelled, this is a
                `JobExecutionError`.
                Otherwise this is `None`.
        """
        try:
            with open(task.output_file_local) as f:
                output = json.load(f)
            success = output[0]

            if success:
                # Task succeeded
                result = output[1]
                return (result, None)
            else:
                # Task failed in a controlled way, and produced an `output`
                # object which is a dictionary with required keys
                # `exc_type_name` and `traceback_string` and with optional
                # keys `workflow_task_order`, `workflow_task_id` and
                # `task_name`.
                exc_proxy = output[1]
                exc_type_name = exc_proxy.get("exc_type_name")
                logger.debug(
                    f"Output file contains a '{exc_type_name}' exception."
                )
                traceback_string = output[1].get("traceback_string")
                exception = TaskExecutionError(
                    traceback_string,
                    workflow_task_id=task.workflow_task_id,
                    workflow_task_order=task.workflow_task_order,
                    task_name=task.task_name,
                )
                return (None, exception)

        except Exception as e:
            exception = JobExecutionError(f"ERROR, {str(e)}")
            # If job was scancelled and task failed, replace
            # exception with a shutdown-related one.
            if was_job_scancelled:
                logger.debug(
                    "Replacing exception with a shutdown-related one, "
                    f"for {task.index=}."
                )
                exception = SHUTDOWN_EXCEPTION
            return (None, exception)
        finally:
            Path(task.input_file_local).unlink(missing_ok=True)
            Path(task.output_file_local).unlink(missing_ok=True)

    def _extract_slurm_error(self: Self, slurm_job: SlurmJob) -> str | None:
        """
        Extract stderr of SLURM job, or `None`.

        Note: this method reads the _local_ stderr file, and then it should
        always be called _after_ fetching remote artifacts (e.g. in an SSH
        deployment).
        """

        stderr_path = slurm_job.slurm_stderr_local_path

        if not stderr_path.exists():
            return None

        try:
            with open(stderr_path) as f:
                stderr_lines = [
                    line
                    for line in f.readlines()
                    if not ignore_stderr_line(line)
                ]
                stderr_content = "\n".join(stderr_lines)
                stderr_content = stderr_content.strip()
            if stderr_content:
                return stderr_content
        except Exception as e:
            logger.error(f"Failed to read SLURM stderr file: {e}")

        return None

    def _set_executor_error_log(self: Self, slurm_jobs: list[SlurmJob]) -> None:
        """
        If `executor_error_log` is unset, update it based on a list of jobs.

        Notes:
        1. This method must be executed **after** `_fetch_artifacts`.
        2. This method only captures the first error it finds.
        """
        if self.executor_error_log is not None:
            # `executor_error_log` is already set, exit
            return
        for slurm_job in slurm_jobs:
            slurm_error = self._extract_slurm_error(slurm_job)
            if slurm_error is not None:
                logger.warning(f"SLURM error detected: {slurm_error}")
                self.executor_error_log = slurm_error
                return

    def is_shutdown(self) -> bool:
        return self.shutdown_file.exists()

    def _raise_if_detached(self) -> None:
        """
        Raise `JobDetached` if this process was asked to detach or the detach
        file exists, without cancelling SLURM jobs or updating the database.

        Raises:
            JobDetached:
        """
        if is_detach_requested() or self.detach_file.exists():
            logger.info(
                "[_raise_if_detached] Detach requested, leave SLURM jobs "
                f"{self.job_ids} running."
            )
            raise JobDetached()

    @property
    def job_ids(self) -> list[str]:
        """
        Keys of `self.jobs`
        """
        return list(self.jobs.keys())

    @property
    def job_ids_int(self) -> list[int]:
        # Adopted jobs may already be in the record of the interrupted run
        return [
            int(job_id)
            for job_id in self.jobs.keys()
            if job_id not in self._recorded_job_ids
        ]

    def wait_and_check_shutdown(self) -> list[str]:
        """
        Wait at most `self.poll_interval`, while also checking for shutdown.
        """
        # Sleep for `self.poll_interval`, but keep checking for shutdowns
        start_time = time.perf_counter()
        # Always wait at least 0.2 (note: this is for cases where
        # `poll_interval=0`).
        waiting_time = max(self.poll_interval, 0.2)
        max_time = start_time + waiting_time
        logger.debug(
            "[wait_and_check_shutdown] "
            f"I will wait at most {self.poll_interval} s, "
            f"in blocks of {self.poll_interval_internal} s."
        )

        while time.perf_counter() < max_time:
            self._raise_if_detached()
            if self.is_shutdown():
                logger.info("[wait_and_check_shutdown] Shutdown file detected")
                scancelled_job_ids = self.scancel_jobs()
                logger.info(f"[wait_and_check_shutdown] {scancelled_job_ids=}")
                return scancelled_job_ids
            time.sleep(self.poll_interval_internal)

        logger.debug("[wait_and_check_shutdown] No shutdown file detected")
        return []

    def _check_no_active_jobs(self) -> None:
        if self.jobs != {}:
            raise JobExecutionError(
                "Unexpected branch: jobs must be empty before new submissions."
            )

    def submit(
        self,
        *,
        base_command: str,
        workflow_task_order: int,
        workflow_task_id: int,
        task_name: str,
        parameters: dict[str, Any],
        history_unit_id: int,
        task_files: TaskFiles,
        config: SlurmConfig,
        task_type: SubmitTaskType,
        user_id: int,
    ) -> tuple[Any, Exception | None]:
        """
        Run a single fractal task.

        Args:
            base_command:
            workflow_task_order:
            workflow_task_id:
            task_name:
            parameters: Dictionary of parameters.
            history_unit_id:
                Database ID of the corresponding `HistoryUnit` entry.
            task_type: Task type.
            task_files: `TaskFiles` object.
            config: Runner-specific parameters.
            user_id:
        """
        logger.debug("[submit] START")

        # Always refresh `executor_error_log` before starting a task
        self.executor_error_log = None

        config = self._enrich_slurm_config(config)

        try:
            workdir_local = task_files.wftask_subfolder_local
            workdir_remote = task_files.wftask_subfolder_remote

            self._raise_if_detached()
            if self.is_shutdown():
                with next(get_sync_db()) as db:
                    update_history_unit_no_commit(
                        history_unit_id=history_unit_id,
                        status=HistoryUnitStatus.FAILED,
                        db_sync=db,
                    )
                    db.commit()

                return None, SHUTDOWN_EXCEPTION

            self._check_no_active_jobs()

            # Validation phase
            self.validate_submit_parameters(
                parameters=parameters,
                task_type=task_type,
            )
            self._load_existing_jobs()

            # Create task subfolder
            logger.debug("[submit] Create local/remote folders - START")
            # When adopting, the folder of the interrupted task already exists
            if self.adopt_since is None or not workdir_local.is_dir():
                self._mkdir_local_folder(folder=workdir_local.as_posix())
            self._mkdir_remote_folder(folder=workdir_remote.as_posix())
            logger.debug("[submit] Create local/remote folders - END")

            # Submission phase
            slurm_job = SlurmJob(
                prefix=task_files.prefix,
                workdir_local=workdir_local,
                workdir_remote=workdir_remote,
                tasks=[
                    SlurmTask(
                        prefix=task_files.prefix,
                        index=0,
                        component=task_files.component,
                        parameters=parameters,
                        workdir_remote=workdir_remote,
                        workdir_local=workdir_local,
                        task_files=task_files,
                        workflow_task_order=workflow_task_order,
                        workflow_task_id=workflow_task_id,
                        task_name=task_name,
                    )
                ],
            )

            config.parallel_tasks_per_job = 1
            submit_command = self._prepare_single_slurm_job(
                base_command=base_command,
                slurm_job=slurm_job,
                slurm_config=config,
            )
            if not self._adopt(slurm_job):
                self._send_many_job_inputs(
                    workdir_local=workdir_local,
                    workdir_remote=workdir_remote,
                    slurm_jobs=[slurm_job],
                )
                self._submit_single_sbatch(
                    submit_command=submit_command,
                    slurm_job=slurm_job,
                )
            logger.debug(f"[submit] END submission phase, {self.job_ids=}")

            create_accounting_record_slurm(
                user_id=user_id,
                slurm_job_ids=self.job_ids_int,
                fractal_job_id=self.fractal_job_id,
                resource_id=self.resource_id,
            )

            # Retrieval phase
            logger.debug("[submit] START retrieval phase")
            scancelled_job_ids = []
            while len(self.jobs) > 0:
                # Look for finished jobs
                finished_job_ids = self._get_finished_jobs(job_ids=self.job_ids)
                logger.debug(f"[submit] {finished_job_ids=}")
                finished_jobs = [
                    self.jobs[_slurm_job_id]
                    for _slurm_job_id in finished_job_ids
                ]

                self._fetch_artifacts(finished_jobs)

                # Extract SLURM errors
                self._set_executor_error_log(finished_jobs)

                with next(get_sync_db()) as db:
                    for slurm_job_id in finished_job_ids:
                        logger.debug(f"[submit] Now process {slurm_job_id=}")
                        slurm_job = self.jobs.pop(slurm_job_id)
                        was_job_scancelled = slurm_job_id in scancelled_job_ids
                        result, exception = self._postprocess_single_task(
                            task=slurm_job.tasks[0],
                            was_job_scancelled=was_job_scancelled,
                        )

                        if exception is not None:
                            update_history_unit_no_commit(
                                history_unit_id=history_unit_id,
                                status=HistoryUnitStatus.FAILED,
                                db_sync=db,
                            )
                        else:
                            if task_type not in [
                                TaskType.COMPOUND,
                                TaskType.CONVERTER_COMPOUND,
                            ]:
                                update_history_unit_no_commit(
                                    history_unit_id=history_unit_id,
                                    status=HistoryUnitStatus.DONE,
                                    db_sync=db,
                                )
                        db.commit()

                if len(self.jobs) > 0:
                    scancelled_job_ids = self.wait_and_check_shutdown()

            logger.debug("[submit] END")
            return result, exception

        except Exception as e:
            # E.g. SSH closed at shutdown: not a failure, if detaching
            self._raise_if_detached()
            logger.error(
                f"[submit] Unexpected exception. Original error: {str(e)}"
            )
            with next(get_sync_db()) as db:
                update_history_unit_no_commit(
                    history_unit_id=history_unit_id,
                    status=HistoryUnitStatus.FAILED,
                    db_sync=db,
                )
                db.commit()
            self.scancel_jobs()
            return None, e

    def multisubmit(
        self,
        *,
        base_command: str,
        workflow_task_order: int,
        workflow_task_id: int,
        task_name: str,
        list_parameters: list[dict[str, Any]],
        history_unit_ids: list[int],
        list_task_files: list[TaskFiles],
        task_type: MultisubmitTaskType,
        config: SlurmConfig,
        user_id: int,
    ) -> tuple[dict[int, Any], dict[int, BaseException]]:
        """
        Run a parallel fractal task.

        Note: `list_parameters`, `list_task_files` and `history_unit_ids`
        have the same size. For parallel tasks, this is also the number of
        input images, while for compound tasks these can differ.

        Args:
            base_command:
            workflow_task_order:
            workflow_task_id:
            task_name:
            list_parameters:
                List of dictionaries of parameters (each one must include
                `zarr_urls` key).
            history_unit_ids:
                Database IDs of the corresponding `HistoryUnit` entries.
            list_task_files: `TaskFiles` objects.
            task_type: Task type.
            config: Runner-specific parameters.
            user_id:
        """

        # Always refresh `executor_error_log` before starting a task
        self.executor_error_log = None

        config = self._enrich_slurm_config(config)

        results: dict[int, Any] = {}
        exceptions: dict[int, BaseException] = {}

        logger.debug(f"[multisubmit] START, {len(list_parameters)=}")
        try:
            self._raise_if_detached()
            if self.is_shutdown():
                if task_type == TaskType.PARALLEL:
                    with next(get_sync_db()) as db:
                        bulk_update_status_of_history_unit(
                            history_unit_ids=history_unit_ids,
                            status=HistoryUnitStatus.FAILED,
                            db_sync=db,
                        )
                results = {}
                exceptions = {
                    ind: SHUTDOWN_EXCEPTION
                    for ind in range(len(list_parameters))
                }
                return results, exceptions

            self._check_no_active_jobs()
            self.validate_multisubmit_parameters(
                list_parameters=list_parameters,
                task_type=task_type,
                list_task_files=list_task_files,
                history_unit_ids=history_unit_ids,
            )
            self._load_existing_jobs()

            workdir_local = list_task_files[0].wftask_subfolder_local
            workdir_remote = list_task_files[0].wftask_subfolder_remote

            # Create local&remote task subfolders
            if task_type == TaskType.PARALLEL:
                # When adopting, the folder of the interrupted task exists
                if self.adopt_since is None or not workdir_local.is_dir():
                    self._mkdir_local_folder(workdir_local.as_posix())
                self._mkdir_remote_folder(folder=workdir_remote.as_posix())

            # NOTE: chunking has already taken place in `get_slurm_config`,
            # so that `config.tasks_per_job` is now set.

            # Divide arguments in batches of `tasks_per_job` tasks each
            tot_tasks = len(list_parameters)
            args_batches = []
            batch_size = config.batch_size_or_one
            for ind_chunk in range(0, tot_tasks, batch_size):
                args_batches.append(
                    list_parameters[ind_chunk : ind_chunk + batch_size]  # noqa
                )
            _verify_batch_sizes(
                num_batches=len(args_batches),
                tot_tasks=tot_tasks,
                batch_size=config.batch_size_or_one,
            )

            # Part 1/3: Iterate over chunks, prepare SlurmJob objects
            logger.debug("[multisubmit] Prepare `SlurmJob`s.")
            jobs_to_submit = []
            for ind_batch, chunk in enumerate(args_batches):
                # Read prefix based on the first task of this batch
                prefix = list_task_files[ind_batch * batch_size].prefix
                tasks = []
                for ind_chunk, parameters in enumerate(chunk):
                    index = (ind_batch * batch_size) + ind_chunk
                    tasks.append(
                        SlurmTask(
                            prefix=prefix,
                            index=index,
                            component=list_task_files[index].component,
                            workdir_local=workdir_local,
                            workdir_remote=workdir_remote,
                            parameters=parameters,
                            zarr_url=parameters["zarr_url"],
                            task_files=list_task_files[index],
                            workflow_task_order=workflow_task_order,
                            workflow_task_id=workflow_task_id,
                            task_name=task_name,
                        ),
                    )
                jobs_to_submit.append(
                    SlurmJob(
                        prefix=prefix,
                        workdir_local=workdir_local,
                        workdir_remote=workdir_remote,
                        tasks=tasks,
                    )
                )

            submit_commands = []
            for slurm_job in jobs_to_submit:
                submit_commands.append(
                    self._prepare_single_slurm_job(
                        base_command=base_command,
                        slurm_job=slurm_job,
                        slurm_config=config,
                    )
                )
            # Adopted jobs need no inputs to be sent (with `slurm_ssh`, it
            # would overwrite their remote files)
            jobs_and_commands = [
                (slurm_job, submit_command)
                for slurm_job, submit_command in zip(
                    jobs_to_submit, submit_commands
                )
                if not self._adopt(slurm_job)
            ]
            if jobs_and_commands:
                self._send_many_job_inputs(
                    workdir_local=workdir_local,
                    workdir_remote=workdir_remote,
                    slurm_jobs=[
                        slurm_job for slurm_job, _ in jobs_and_commands
                    ],
                )
            for slurm_job, submit_command in jobs_and_commands:
                self._submit_single_sbatch(
                    submit_command=submit_command,
                    slurm_job=slurm_job,
                )
            logger.info(f"[multisubmit] END submission phase, {self.job_ids=}")

        except Exception as e:
            # E.g. SSH closed at shutdown: not a failure, if detaching
            self._raise_if_detached()
            logger.error(
                "[multisubmit] Unexpected exception during submission."
                f" Original error {str(e)}"
            )
            self.scancel_jobs()
            if task_type == TaskType.PARALLEL:
                with next(get_sync_db()) as db:
                    bulk_update_status_of_history_unit(
                        history_unit_ids=history_unit_ids,
                        status=HistoryUnitStatus.FAILED,
                        db_sync=db,
                    )
            results: dict[int, Any] = {}
            exceptions: dict[int, BaseException] = {
                ind: e for ind in range(len(list_parameters))
            }
            return results, exceptions

        finally:
            # Always create a `AccountingRecordSlurm` row, even if the SLURM
            # jobs have already been `scancel`-led - useful for accounting.
            create_accounting_record_slurm(
                user_id=user_id,
                slurm_job_ids=self.job_ids_int,
                fractal_job_id=self.fractal_job_id,
                resource_id=self.resource_id,
            )

        # Retrieval phase
        logger.debug("[multisubmit] START retrieval phase")
        scancelled_job_ids = []
        while len(self.jobs) > 0:
            # Look for finished jobs
            finished_job_ids = self._get_finished_jobs(job_ids=self.job_ids)
            logger.debug(f"[multisubmit] {finished_job_ids=}")
            finished_jobs = [
                self.jobs[_slurm_job_id] for _slurm_job_id in finished_job_ids
            ]

            fetch_artifacts_exception = None
            try:
                self._fetch_artifacts(finished_jobs)
            except Exception as e:
                self._raise_if_detached()
                logger.error(
                    "[multisubmit] Unexpected exception in "
                    "`_fetch_artifacts`. "
                    f"Original error: {str(e)}"
                )
                fetch_artifacts_exception = e

            # Extract SLURM errors
            self._set_executor_error_log(finished_jobs)

            with next(get_sync_db()) as db:
                for slurm_job_id in finished_job_ids:
                    logger.debug(f"[multisubmit] Now process {slurm_job_id=}")
                    slurm_job = self.jobs.pop(slurm_job_id)
                    for task in slurm_job.tasks:
                        logger.debug(f"[multisubmit] Now process {task.index=}")
                        was_job_scancelled = slurm_job_id in scancelled_job_ids
                        if fetch_artifacts_exception is not None:
                            result = None
                            exception = fetch_artifacts_exception
                        else:
                            try:
                                (
                                    result,
                                    exception,
                                ) = self._postprocess_single_task(
                                    task=task,
                                    was_job_scancelled=was_job_scancelled,
                                )
                            except Exception as e:
                                self._raise_if_detached()
                                logger.error(
                                    "[multisubmit] Unexpected exception in "
                                    "`_postprocess_single_task`. "
                                    f"Original error: {str(e)}"
                                )
                                result = None
                                exception = e
                        # Note: the relevant done/failed check is based on
                        # whether `exception is None`. The fact that
                        # `result is None` is not relevant for this purpose.
                        if exception is not None:
                            exceptions[task.index] = exception
                            if task_type == TaskType.PARALLEL:
                                update_history_unit_no_commit(
                                    history_unit_id=history_unit_ids[
                                        task.index
                                    ],
                                    status=HistoryUnitStatus.FAILED,
                                    db_sync=db,
                                )
                        else:
                            results[task.index] = result
                            if task_type == TaskType.PARALLEL:
                                update_history_unit_no_commit(
                                    history_unit_id=history_unit_ids[
                                        task.index
                                    ],
                                    status=HistoryUnitStatus.DONE,
                                    db_sync=db,
                                )
                db.commit()
            if len(self.jobs) > 0:
                scancelled_job_ids = self.wait_and_check_shutdown()

        logger.debug("[multisubmit] END")
        return results, exceptions

    def check_fractal_server_versions(self) -> None:
        """
        Compare fractal-server versions of local/remote Python interpreters.
        """

        # Fetch remote fractal-server version
        cmd = (
            f"{self.python_worker_interpreter} "
            "-m fractal_server.runner.versions"
        )
        if self.slurm_runner_type == "ssh":
            stdout = self._run_remote_cmd(cmd)
        elif self.python_worker_interpreter == sys.executable:
            # Skip if local and worker interpreters are the same
            return
        else:
            # Run a local command (with the same user that runs fractal) for the
            # worker interpreter. Note that this worker typically belongs (or it
            # must be accessible) to the fractal-running user.
            stdout = self._run_local_cmd(cmd)
        worker_version = json.loads(stdout.strip("\n"))["fractal_server"]

        # Verify local/remote version match
        if worker_version != __VERSION__:
            error_msg = (
                "Fractal-server version mismatch.\n"
                "Local interpreter: "
                f"({sys.executable}): {__VERSION__}.\n"
                "Remote interpreter: "
                f"({self.python_worker_interpreter}): {worker_version}."
            )
            logger.error(error_msg)
            raise RuntimeError(error_msg)

    def scancel_jobs(self) -> list[str]:
        logger.info("[scancel_jobs] START")
        scancelled_job_ids = self.job_ids
        logger.info(f"[scancel_jobs] {len(scancelled_job_ids)=}")
        if self.jobs:
            scancel_string = " ".join(scancelled_job_ids)
            scancel_cmd = f"scancel {scancel_string}"
            logger.warning(f"[scancel_jobs] {scancel_string}")
            try:
                self._run_remote_cmd(scancel_cmd)
            except Exception as e:
                logger.error(
                    "[scancel_jobs] `scancel` command failed. "
                    f"Original error:\n{str(e)}"
                )
        logger.info("[scancel_jobs] END")
        return scancelled_job_ids

    def validate_slurm_jobs_workdirs(
        self,
        slurm_jobs: list[SlurmJob],
    ) -> None:
        """
        Check that a list of `SlurmJob`s have homogeneous working folders.
        """
        set_workdir_local = {_job.workdir_local for _job in slurm_jobs}
        set_workdir_remote = {_job.workdir_remote for _job in slurm_jobs}
        if len(set_workdir_local) > 1:
            raise ValueError(f"Non-unique values in {set_workdir_local=}.")
        if len(set_workdir_remote) > 1:
            raise ValueError(f"Non-unique values in {set_workdir_remote=}.")
