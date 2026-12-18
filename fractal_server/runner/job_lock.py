"""
A PostgreSQL advisory lock per Fractal job, held by the process that runs the
job (see `submit_workflow`), so that a resume never starts a second run of a
job which still runs in another worker, process or host.

The lock lives in a dedicated database session (not in the connection pool),
so it is released when the run ends, and also when its process is killed
(PostgreSQL ends the session of a closed connection).
"""

from sqlalchemy import Connection
from sqlalchemy import Engine
from sqlalchemy import create_engine
from sqlalchemy import text
from sqlalchemy.pool import NullPool

from fractal_server.config import get_db_settings
from fractal_server.logger import set_logger
from fractal_server.syringe import Inject

logger = set_logger(__name__)

# First key of `pg_try_advisory_lock(int4, int4)`, the second is the job ID
JOB_LOCK_NAMESPACE = 0x4652414A  # "FRAJ"

_engine: Engine | None = None


def _get_engine() -> Engine:
    global _engine
    url = Inject(get_db_settings).DATABASE_URL
    if _engine is None or _engine.url != url:
        _engine = create_engine(url, poolclass=NullPool)
    return _engine


class JobLock:
    """
    Advisory lock of a Fractal job.

    Attributes:
        job_id:
    """

    job_id: int
    _connection: Connection | None = None

    def __init__(self, job_id: int):
        self.job_id = job_id

    @property
    def locked(self) -> bool:
        return self._connection is not None

    def acquire(self) -> bool:
        """
        Take the lock, without waiting.

        Returns:
            Whether the lock was taken (`False` if another session holds it).
        """
        if self.locked:
            return True
        connection = _get_engine().connect()
        try:
            # Not in a transaction: the lock is held for the whole session
            connection = connection.execution_options(
                isolation_level="AUTOCOMMIT"
            )
            locked = connection.execute(
                text("SELECT pg_try_advisory_lock(:namespace, :job_id)"),
                dict(namespace=JOB_LOCK_NAMESPACE, job_id=self.job_id),
            ).scalar_one()
        except BaseException:
            connection.close()
            raise
        if not locked:
            connection.close()
            return False
        self._connection = connection
        logger.debug(f"[JobLock] Locked job {self.job_id}.")
        return True

    def release(self) -> None:
        if self._connection is not None:
            # Closing the connection ends the session, and so the lock
            self._connection.close()
            self._connection = None
            logger.debug(f"[JobLock] Released job {self.job_id}.")
