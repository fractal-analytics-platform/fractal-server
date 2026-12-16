from collections.abc import AsyncGenerator
from collections.abc import Generator
from typing import Callable

from sqlalchemy import URL
from sqlalchemy import create_engine
from sqlalchemy.engine.base import Engine
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.ext.asyncio.engine import AsyncEngine
from sqlalchemy.orm import Session
from sqlalchemy.orm import Session as DBSyncSession
from sqlalchemy.orm import sessionmaker

from fractal_server.config import get_db_settings
from fractal_server.json_utils import json_dumps
from fractal_server.logger import set_logger
from fractal_server.syringe import Inject

logger = set_logger(__name__)


def _get_engine_attrs() -> dict[str, URL | str | bool | Callable]:
    db_settings = Inject(get_db_settings)
    return dict(
        url=db_settings.DATABASE_URL,
        echo=(db_settings.DB_ECHO == "true"),
        future=True,
        pool_pre_ping=True,
        json_serializer=json_dumps,
    )


class DB:
    """
    DB class
    """

    @classmethod
    def _set_async_db(cls) -> None:
        cls._engine_async = create_async_engine(**_get_engine_attrs())
        cls._async_session_maker = async_sessionmaker(
            cls._engine_async,
            class_=AsyncSession,
            expire_on_commit=False,
        )

    @classmethod
    def engine_async(cls) -> AsyncEngine:
        """
        Return the async engine if set, or create it and return it.
        """
        try:
            return cls._engine_async
        except AttributeError:
            cls._set_async_db()
            return cls._engine_async

    @classmethod
    def session_maker_async(cls) -> async_sessionmaker[AsyncSession]:
        """
        Return the async session maker if set, or create it and return it.

        This can be used directly as in
        ```
        async with DB.session_maker_async() as session:
            session.execute(...)
        ```
        """
        try:
            return cls._async_session_maker()
        except AttributeError:
            cls._set_async_db()
            return cls._async_session_maker()

    @classmethod
    async def get_async_db(cls) -> AsyncGenerator[AsyncSession, None]:
        """
        Get async database session, to be used as a FastAPI dependency.

        Usage as `async for session in DB.get_async_db()` is NOT recommended,
        due to flaky behavior during cleanup (at least in tests).
        """
        async with cls.session_maker_async() as async_session:
            yield async_session

    @classmethod
    def _set_sync_db(cls) -> None:
        cls._engine_sync = create_engine(**_get_engine_attrs())
        cls._sync_session_maker = sessionmaker(cls._engine_sync)

    @classmethod
    def engine_sync(cls) -> Engine:
        try:
            return cls._engine_sync
        except AttributeError:
            cls._set_sync_db()
            return cls._engine_sync

    @classmethod
    def session_maker_sync(cls) -> sessionmaker[Session]:
        """
        Return the sync session maker if set, or create it and return it.

        This can be used directly as in
        ```
        with DB.session_maker_sync() as session:
            session.execute(...)
        ```
        """
        try:
            return cls._sync_session_maker()
        except AttributeError:
            cls._set_async_db()
            return cls._sync_session_maker()

    @classmethod
    def get_sync_db(cls) -> Generator[DBSyncSession, None, None]:
        """
        Get sync database session.

        This is convenient to use as a FastAPI dependency.
        """
        with cls.session_maker_sync() as sync_session:
            yield sync_session


get_async_db = DB.get_async_db
get_sync_db = DB.get_sync_db
