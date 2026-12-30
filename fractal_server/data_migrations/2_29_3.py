import logging

from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update

from fractal_server.app.db import DB
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2 import ProjectV2
from fractal_server.data_migrations.tools import _check_current_version


def fix_db():
    """
    Set `JobV2.resource_id` to the `resource_id` of the related project.

    Jobs with no related project (because it was deleted) are left unchanged,
    with `resource_id=None`.
    """
    logger = logging.getLogger("fix_db")
    logger.warning("START execution of fix_db function")

    _check_current_version("2.29.3")

    with DB.session_maker_sync() as db:
        res = db.execute(
            update(JobV2)
            .where(JobV2.resource_id.is_(None))
            .where(JobV2.project_id == ProjectV2.id)
            .values(resource_id=ProjectV2.resource_id)
            .execution_options(synchronize_session=False)
        )
        db.commit()
        logger.warning(f"Set `resource_id` for {res.rowcount} jobs.")

        missing = db.execute(
            select(func.count(JobV2.id)).where(JobV2.resource_id.is_(None))
        ).scalar_one()
        logger.warning(
            f"{missing} jobs have no related project, and were not updated."
        )

    logger.warning("END of execution of fix_db function")
