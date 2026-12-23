"""
Resume of interrupted jobs, at server startup or from the admin endpoints.

See `fractal_server.runner.v2.resume` for the plan and its application.
"""

from datetime import datetime
from pathlib import Path
from threading import Thread
from typing import Any

from fastapi import FastAPI
from sqlalchemy import select

from fractal_server.app.db import get_sync_db
from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.app.models import UserOAuth
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2 import ProjectV2
from fractal_server.app.routes.api.v2.submit import FRACTAL_CACHE_DIR
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.app.schemas.v2 import is_ssh_resource_type
from fractal_server.logger import set_logger
from fractal_server.runner.v2.resume import ResumeAction
from fractal_server.runner.v2.resume import ResumeError
from fractal_server.runner.v2.resume import ResumePlan
from fractal_server.runner.v2.resume import apply_resume_plan
from fractal_server.runner.v2.resume import plan_resume
from fractal_server.runner.v2.submit_workflow import submit_workflow
from fractal_server.ssh._fabric import FractalSSHList
from fractal_server.utils import get_server_start

logger = set_logger(__name__)


def _submit_workflow_kwargs(
    *, job_id: int, fractal_ssh_list: FractalSSHList | None
) -> dict[str, Any]:
    """
    Arguments of `submit_workflow` for a job, as in the submit endpoint.
    """
    with next(get_sync_db()) as db:
        job = db.get_one(JobV2, job_id)
        user = (
            db.execute(
                select(UserOAuth).where(UserOAuth.email == job.user_email)
            )
            .unique()
            .scalar_one()
        )
        profile = db.get_one(Profile, user.profile_id)
        resource = db.get_one(Resource, profile.resource_id)
        project = db.get_one(ProjectV2, job.project_id)
        # eg. if an admin moved the user to another resource
        if resource.id != project.resource_id:
            raise ValueError(
                f"User {user.email} is not on the resource of project "
                f"{project.id} anymore."
            )
        fractal_ssh = None
        if is_ssh_resource_type(resource.type):
            fractal_ssh = fractal_ssh_list.get(
                host=resource.host,
                user=profile.username,
                key_path=profile.ssh_key_path,
            )
        db.expunge(resource)
        db.expunge(profile)
        return dict(
            workflow_id=job.workflow_id,
            dataset_id=job.dataset_id,
            job_id=job.id,
            user_id=user.id,
            worker_init=job.worker_init,
            user_cache_dir=Path(
                user.project_dirs[0], FRACTAL_CACHE_DIR
            ).as_posix(),
            fractal_ssh=fractal_ssh,
            resource=resource,
            profile=profile,
        )


def resume_job(
    *,
    job_id: int,
    started_before: datetime,
    fractal_ssh_list: FractalSSHList | None,
    force: bool = False,
) -> tuple[ResumePlan | None, dict[str, Any] | None]:
    """
    Plan and apply the resume of a job.

    Returns:
        The plan (`None` if the job does not exist), and the arguments of
        `submit_workflow` if the job must run again.
    """
    plan = plan_resume(
        job_id=job_id, started_before=started_before, force=force
    )
    if plan is None or plan.action == ResumeAction.NONE:
        return plan, None
    if plan.action != ResumeAction.RESUME:
        apply_resume_plan(plan=plan, started_before=started_before)
        return plan, None
    # Before apply, so that a failure leaves the job untouched
    kwargs = _submit_workflow_kwargs(
        job_id=job_id, fractal_ssh_list=fractal_ssh_list
    )
    kwargs["resume"] = apply_resume_plan(
        plan=plan, started_before=started_before
    )
    return plan, kwargs


def _resume_jobs(app: FastAPI) -> None:
    started_before = get_server_start()
    try:
        with next(get_sync_db()) as db:
            job_ids = (
                db.execute(
                    select(JobV2.id)
                    .where(JobV2.status == JobStatusType.SUBMITTED)
                    .where(JobV2.start_timestamp < started_before)
                    .order_by(JobV2.id)
                )
                .scalars()
                .all()
            )
    except Exception as e:
        logger.error(f"Cannot list the interrupted jobs. Original error: {e}")
        return
    logger.info(f"Interrupted jobs: {job_ids}.")
    for job_id in job_ids:
        try:
            plan, kwargs = resume_job(
                job_id=job_id,
                started_before=started_before,
                fractal_ssh_list=app.state.fractal_ssh_list,
            )
        except ResumeError as e:
            logger.info(f"Job {job_id} skipped: {e}")
            continue
        except Exception as e:
            logger.error(f"Job {job_id} failed to resume. Original error: {e}")
            continue
        if plan is None:
            continue
        logger.info(
            f"Job {job_id}: {plan.action}. {plan.reason} "
            f"Warnings: {plan.warnings}"
        )
        if kwargs is not None:
            app.state.jobs.append(job_id)
            # Daemon, not to delay a server stop (it is resumed afterwards)
            Thread(target=submit_workflow, kwargs=kwargs, daemon=True).start()


def resume_jobs_on_startup(app: FastAPI) -> None:
    """
    Resume or close, in the background, the jobs interrupted by a server stop.

    Every gunicorn worker runs this: `apply_resume_plan` gives each job to
    only one of them. Errors are logged, not raised.
    """
    Thread(target=_resume_jobs, args=(app,), daemon=True).start()
