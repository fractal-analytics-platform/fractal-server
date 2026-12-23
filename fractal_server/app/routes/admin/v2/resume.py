"""
Admin endpoints for the resume of interrupted jobs.
"""

from fastapi import APIRouter
from fastapi import BackgroundTasks
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Request
from fastapi import status
from fastapi.concurrency import run_in_threadpool
from sqlalchemy import select

from fractal_server.app.db import AsyncSession
from fractal_server.app.db import get_async_db
from fractal_server.app.models import UserOAuth
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.resume import resume_job
from fractal_server.app.routes.auth import current_superuser_act
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.runner.v2.resume import ResumeAction
from fractal_server.runner.v2.resume import ResumePlan
from fractal_server.runner.v2.resume import plan_resume
from fractal_server.runner.v2.submit_workflow import submit_workflow
from fractal_server.utils import get_server_start

router = APIRouter()


@router.get("/", response_model=list[ResumePlan])
async def get_resume_plans(
    superuser: UserOAuth = Depends(current_superuser_act),
    db: AsyncSession = Depends(get_async_db),
) -> list[ResumePlan]:
    """
    What a resume would do with each `submitted` job, without changes.
    """
    res = await db.execute(
        select(JobV2.id)
        .where(JobV2.status == JobStatusType.SUBMITTED)
        .order_by(JobV2.id)
    )
    started_before = get_server_start()
    plans = []
    for job_id in res.scalars().all():
        plan = await run_in_threadpool(
            plan_resume, job_id=job_id, started_before=started_before
        )
        if plan is not None:
            plans.append(plan)
    return plans


@router.post("/job/{job_id}/", response_model=ResumePlan)
async def resume_interrupted_job(
    job_id: int,
    request: Request,
    background_tasks: BackgroundTasks,
    force: bool = False,
    superuser: UserOAuth = Depends(current_superuser_act),
) -> ResumePlan:
    """
    Resume or close an interrupted job, as at server startup.

    Args:
        force:
            Also resume a job started after the server start (e.g. left by
            the crash of a single worker). Check first that no server process
            runs it, or it runs twice.
    """
    try:
        plan, kwargs = await run_in_threadpool(
            resume_job,
            job_id=job_id,
            started_before=get_server_start(),
            fractal_ssh_list=request.app.state.fractal_ssh_list,
            force=force,
        )
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Cannot resume job {job_id}. Original error: {e}",
        )
    if plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found.",
        )
    if plan.action == ResumeAction.NONE:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=plan.reason,
        )
    if kwargs is not None:
        background_tasks.add_task(submit_workflow, **kwargs)
        request.app.state.jobs.append(job_id)
    return plan
