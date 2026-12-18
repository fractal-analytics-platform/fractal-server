"""
Runner backend subsystem root V2

This module is the single entry point to the runner backend subsystem V2.
Other subsystems should only import this module and not its submodules or
the individual backends.
"""

import os
import traceback
from functools import partial
from pathlib import Path
from typing import Protocol

from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import Session as DBSyncSession

from fractal_server.app.db import DB
from fractal_server.app.models.v2 import DatasetV2
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2 import Profile
from fractal_server.app.models.v2 import Resource
from fractal_server.app.models.v2 import WorkflowV2
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.logger import get_logger
from fractal_server.logger import reset_logger_handlers
from fractal_server.logger import set_logger
from fractal_server.runner.detach import track_active_job
from fractal_server.runner.exceptions import JobDetached
from fractal_server.runner.exceptions import JobExecutionError
from fractal_server.runner.executors.base_runner import BaseRunner
from fractal_server.runner.executors.local.runner import LocalRunner
from fractal_server.runner.executors.slurm_rest.runner import SlurmRestRunner
from fractal_server.runner.executors.slurm_ssh.runner import SlurmSSHRunner
from fractal_server.runner.executors.slurm_sudo.runner import SlurmSudoRunner
from fractal_server.runner.filenames import DETACH_FILENAME
from fractal_server.runner.filenames import WORKFLOW_LOG_FILENAME
from fractal_server.runner.job_lock import JobLock
from fractal_server.ssh._fabric import FractalSSH
from fractal_server.types import AttributeFilters
from fractal_server.utils import get_timestamp
from fractal_server.zip_tools import _zip_folder_to_file_and_remove

from ._local import process_workflow as local_process_workflow
from ._slurm_rest import process_workflow as slurm_rest_process_workflow
from ._slurm_ssh import process_workflow as slurm_ssh_process_workflow
from ._slurm_sudo import process_workflow as slurm_sudo_process_workflow
from .resume.spec import ResumeSpec

logger = set_logger(__name__)


class ProcessWorkflowType(Protocol):
    def __call__(
        self,
        *,
        workflow: WorkflowV2,
        dataset: DatasetV2,
        workflow_dir_local: Path,
        job_id: int,
        workflow_dir_remote: Path | None,
        first_task_index: int | None,
        last_task_index: int | None,
        logger_name: str,
        job_attribute_filters: AttributeFilters,
        job_type_filters: dict[str, bool],
        user_id: int,
        resource: Resource,
        profile: Profile,
        user_cache_dir: str,
        worker_init: str | None,
        fractal_ssh: FractalSSH | None,
        slurm_account: str | None,
    ) -> None: ...


def _get_process_workflow(resource_type: str) -> ProcessWorkflowType:
    """
    Backend for a resource type.
    """
    match resource_type:
        case ResourceType.LOCAL:
            return local_process_workflow
        case ResourceType.SLURM_SUDO:
            return slurm_sudo_process_workflow
        case ResourceType.SLURM_SSH:
            return slurm_ssh_process_workflow
        case ResourceType.SLURM_REST:
            return slurm_rest_process_workflow
        case _:
            raise ValueError(f"Unknown resource type: {resource_type}.")


def get_runner_class(resource_type: str) -> type[BaseRunner]:
    """
    Runner class for a resource type.
    """
    match resource_type:
        case ResourceType.LOCAL:
            return LocalRunner
        case ResourceType.SLURM_SUDO:
            return SlurmSudoRunner
        case ResourceType.SLURM_SSH:
            return SlurmSSHRunner
        case ResourceType.SLURM_REST:
            return SlurmRestRunner
        case _:
            raise ValueError(f"Unknown resource type: {resource_type}.")


def fail_job(
    *,
    db: DBSyncSession,
    job: JobV2,
    log_msg: str,
    logger_name: str,
    emit_log: bool = False,
) -> None:
    logger = get_logger(logger_name=logger_name)
    if emit_log:
        logger.error(log_msg)
    reset_logger_handlers(logger)
    job = db.get_one(JobV2, job.id)  # refetch, in case it was updated
    job.status = JobStatusType.FAILED
    job.end_timestamp = get_timestamp()
    job.log = log_msg
    db.merge(job)
    db.commit()
    return


def submit_workflow(
    *,
    workflow_id: int,
    dataset_id: int,
    job_id: int,
    user_id: int,
    user_cache_dir: str,
    resource: Resource,
    profile: Profile,
    worker_init: str | None = None,
    fractal_ssh: FractalSSH | None = None,
    resume: ResumeSpec | None = None,
    job_lock: JobLock | None = None,
) -> None:
    """
    Prepares a workflow and applies it to a dataset

    This function wraps the process_workflow one, which is different for each
    backend (e.g. local or slurm backend).

    Args:
        workflow_id:
            ID of the workflow being applied
        dataset_id:
            Dataset ID
        job_id:
            Id of the job record which stores the state for the current
            workflow application.
        user_id:
            User ID.
        worker_init:
            Custom executor parameters that get parsed before the execution of
            each task.
        user_cache_dir:
            Cache directory (namely a path where the user can write). For
            `slurm_sudo` backend, this is both a base directory for
            `job.working_dir_user`. For `slurm_sudo` and `slurm_ssh` backends,
            this is used for `user_local_exports`.
        resource:
            Computational resource to be used for this job (e.g. a SLURM
            cluster).
        profile:
            Computational profile to be used for this job.
        fractal_ssh:
            SSH object, for when `resource.type` is `slurm_ssh` or
            `slurm_rest`.
        resume:
            If set, continue an orphaned job (only for runners with
            `supports_resume`), adopting its existing SLURM jobs.
        job_lock:
            Lock of the job, already taken (by `apply_resume_plan`). If
            unset, it is taken here, and if another process holds it (and so
            runs the job), the job is left alone.
    """
    if job_lock is None:
        job_lock = JobLock(job_id)
        try:
            locked = job_lock.acquire()
        except Exception as e:
            # Run anyway, only a concurrent resume could run the job too
            logger.warning(f"Cannot lock job {job_id}, original error: {e}")
            locked = True
        if not locked:
            logger.error(
                f"Job {job_id} is locked by another process, which runs it."
            )
            return
    try:
        with track_active_job(job_id):
            _submit_workflow(
                workflow_id=workflow_id,
                dataset_id=dataset_id,
                job_id=job_id,
                user_id=user_id,
                user_cache_dir=user_cache_dir,
                resource=resource,
                profile=profile,
                worker_init=worker_init,
                fractal_ssh=fractal_ssh,
                resume=resume,
            )
    finally:
        job_lock.release()


def _submit_workflow(
    *,
    workflow_id: int,
    dataset_id: int,
    job_id: int,
    user_id: int,
    user_cache_dir: str,
    resource: Resource,
    profile: Profile,
    worker_init: str | None = None,
    fractal_ssh: FractalSSH | None = None,
    resume: ResumeSpec | None = None,
) -> None:
    """
    See `submit_workflow`.
    """
    # Declare runner backend and set `process_workflow` function
    logger_name = f"WF{workflow_id}_job{job_id}"
    logger = set_logger(logger_name=logger_name)

    with next(DB.get_sync_db()) as db_sync:
        try:
            job = db_sync.get_one(JobV2, job_id)
        except NoResultFound:
            logger.error(f"JobV2 {job_id} not found.")
            reset_logger_handlers(logger)
            return

        try:
            dataset = db_sync.get_one(DatasetV2, dataset_id)
            workflow = db_sync.get_one(WorkflowV2, workflow_id)
        except NoResultFound:
            log_msg = (
                f"Cannot fetch dataset {dataset_id} "
                f"and/or workflow {workflow_id} "
                f"(as part of job {job_id})."
            )
            logger.error(log_msg)
            fail_job(
                db=db_sync,
                job=job,
                log_msg=log_msg,
                logger_name=logger_name,
                emit_log=False,
            )
            return

        try:
            # Define local/remote folders, and create local folder
            local_job_dir = Path(job.working_dir)
            remote_job_dir = Path(job.working_dir_user)
            # On resume, the folder of the interrupted run is reused
            exist_ok = resume is not None
            match resource.type:
                case ResourceType.LOCAL:
                    local_job_dir.mkdir(parents=True, exist_ok=exist_ok)
                case ResourceType.SLURM_SUDO:
                    original_umask = os.umask(0)
                    local_job_dir.mkdir(
                        parents=True, mode=0o755, exist_ok=exist_ok
                    )
                    os.umask(original_umask)
                case ResourceType.SLURM_SSH | ResourceType.SLURM_REST:
                    local_job_dir.mkdir(parents=True, exist_ok=exist_ok)
            if resume is not None:
                # Left by a detach that the interrupted run did not see
                Path(local_job_dir, DETACH_FILENAME).unlink(missing_ok=True)

        except Exception as e:
            error_type = type(e).__name__
            fail_job(
                db=db_sync,
                job=job,
                log_msg=(
                    f"{error_type} error while creating local job folder."
                    f" Original error: {str(e)}"
                ),
                logger_name=logger_name,
                emit_log=True,
            )
            return

        # After Session.commit() is called, either explicitly or when using a
        # context manager, all objects associated with the Session are expired.
        # https://docs.sqlalchemy.org/en/14/orm/
        #   session_basics.html#opening-and-closing-a-session
        # https://docs.sqlalchemy.org/en/14/orm/
        #   session_state_management.html#refreshing-expiring

        # See issue #928:
        # https://github.com/fractal-analytics-platform/
        #   fractal-server/issues/928

        db_sync.refresh(dataset)
        db_sync.refresh(workflow)
        for wftask in workflow.task_list:
            db_sync.refresh(wftask)

        # Write logs
        log_file_path = local_job_dir / WORKFLOW_LOG_FILENAME
        logger = set_logger(
            logger_name=logger_name,
            log_file_path=log_file_path,
        )
        if resume is None:
            start_msg = f'Start execution of workflow "{workflow.name}"'
        else:
            start_msg = (
                f'Resume execution of workflow "{workflow.name}" after a '
                f"server restart, from task {resume.first_task_index}"
            )
        logger.info(f"{start_msg}; more logs at {str(log_file_path)}")
        logger.debug(f"Resource name: {resource.name}")
        logger.debug(f"Profile name: {profile.name}")
        logger.debug(f"Username: {profile.username}")
        if resource.type in [
            ResourceType.SLURM_SUDO,
            ResourceType.SLURM_SSH,
            ResourceType.SLURM_REST,
        ]:
            logger.debug(f"slurm_account: {job.slurm_account}")
            logger.debug(f"worker_init: {worker_init}")
        logger.debug(f"job.id: {job.id}")
        logger.debug(f"job.working_dir: {job.working_dir}")
        logger.debug(f"job.working_dir_user: {job.working_dir_user}")
        logger.debug(f"job.first_task_index: {job.first_task_index}")
        logger.debug(f"job.last_task_index: {job.last_task_index}")
        logger.debug(f'START workflow "{workflow.name}"')
        job_working_dir = job.working_dir

    resume_note = (
        "Job resumed after a server restart, from task "
        f"{resume.first_task_index}.\n"
        if resume is not None
        else ""
    )
    detached = False
    try:
        process_workflow = _get_process_workflow(resource.type)
        logger.debug(f"Backend: {process_workflow.__module__}")
        first_task_index = job.first_task_index
        job_type_filters = job.type_filters
        if resume is not None:
            runner_class = get_runner_class(resource.type)
            if not runner_class.supports_resume:
                raise RuntimeError(
                    f"{runner_class.__name__} does not support resume."
                )
            process_workflow = partial(
                process_workflow, adopt_since=resume.adopt_since
            )
            first_task_index = resume.first_task_index
            job_type_filters = resume.type_filters
        process_workflow(
            workflow=workflow,
            dataset=dataset,
            job_id=job_id,
            user_id=user_id,
            workflow_dir_local=local_job_dir,
            workflow_dir_remote=remote_job_dir,
            logger_name=logger_name,
            worker_init=worker_init,
            first_task_index=first_task_index,
            last_task_index=job.last_task_index,
            job_attribute_filters=job.attribute_filters,
            job_type_filters=job_type_filters,
            resource=resource,
            profile=profile,
            user_cache_dir=user_cache_dir,
            fractal_ssh=fractal_ssh,
            slurm_account=job.slurm_account,
        )

        logger.info(
            f'End execution of workflow "{workflow.name}"; '
            f"more logs at {str(log_file_path)}"
        )
        logger.debug(f'END workflow "{workflow.name}"')

        # Update job DB entry
        with next(DB.get_sync_db()) as db_sync:
            job = db_sync.get_one(JobV2, job_id)
            job.status = JobStatusType.DONE
            job.end_timestamp = get_timestamp()
            with log_file_path.open("r") as f:
                logs = f.read()
            job.log = logs
            db_sync.merge(job)
            db_sync.commit()

    except JobDetached:
        # App shutdown with `FRACTAL_SHUTDOWN_MODE=detach`: leave the job
        # `submitted` and its folder in place, so that it can be resumed.
        detached = True
        logger.info(
            f'Detached from workflow "{workflow.name}", '
            "the job stays submitted."
        )
        Path(job_working_dir, DETACH_FILENAME).unlink(missing_ok=True)

    except JobExecutionError as e:
        logger.debug(f'FAILED workflow "{workflow.name}", JobExecutionError.')
        logger.info(f'Workflow "{workflow.name}" failed (JobExecutionError).')
        with next(DB.get_sync_db()) as db_sync:
            job = db_sync.get_one(JobV2, job_id)
            fail_job(
                db=db_sync,
                job=job,
                log_msg=(
                    f"{resume_note}JOB ERROR in Fractal job {job.id}:\n"
                    f"TRACEBACK:\n{e.assemble_error()}"
                ),
                logger_name=logger_name,
            )

    except Exception:
        logger.debug(f'FAILED workflow "{workflow.name}", unknown error.')
        logger.info(f'Workflow "{workflow.name}" failed (unkwnon error).')

        current_traceback = traceback.format_exc()
        with next(DB.get_sync_db()) as db_sync:
            job = db_sync.get_one(JobV2, job_id)
            fail_job(
                db=db_sync,
                job=job,
                log_msg=(
                    f"{resume_note}UNKNOWN ERROR in Fractal job {job.id}\n"
                    f"TRACEBACK:\n{current_traceback}"
                ),
                logger_name=logger_name,
            )

    finally:
        reset_logger_handlers(logger)
        if not detached:
            _zip_folder_to_file_and_remove(folder=job_working_dir)
