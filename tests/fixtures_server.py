import time
from collections.abc import AsyncGenerator
from collections.abc import Generator
from typing import Any

import pytest
from asgi_lifespan import LifespanManager
from devtools import debug
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from fractal_server.app.db import DB
from fractal_server.app.db import get_async_db
from fractal_server.app.db import get_sync_db
from fractal_server.app.models import Base
from fractal_server.app.models import LinkUserGroup
from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.app.models import UserGroup
from fractal_server.app.models import UserOAuth
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.app.security import _create_first_user
from fractal_server.config import EmailSettings
from fractal_server.config import OAuthSettings
from fractal_server.config import Settings
from fractal_server.config import get_email_settings
from fractal_server.config import get_oauth_settings
from fractal_server.config import get_settings
from fractal_server.exceptions import HTTPExceptionWithData
from fractal_server.main import data_exception_handler
from fractal_server.syringe import Inject

PROJECT_DIR_PLACEHOLDER = "/fake/placeholder"


@pytest.fixture(scope="function")
def override_settings_factory():
    """
    Returns a function that can be used to override settings.
    """

    original_dependency = Inject._dependencies.get(get_settings, None)

    def _overrride_settings(**kwargs):
        # Create and validate new `Settings` object
        _original_settings = Inject(get_settings)
        _data = _original_settings.model_dump()
        _data.update(kwargs)
        _new_settings = Settings(**_data)

        def _patched_get_settings():
            return _new_settings

        Inject.override(get_settings, _patched_get_settings)

    try:
        yield _overrride_settings

    finally:
        # Restore initial configuration
        if original_dependency is None:
            if get_settings in Inject._dependencies.keys():
                Inject._dependencies.pop(get_settings)
        else:
            Inject._dependencies[get_settings] = original_dependency


@pytest.fixture(scope="function")
def override_email_settings_factory():
    """
    Returns a function that can be used to override email settings.
    """

    original_dependency = Inject._dependencies.get(get_email_settings, None)

    def _overrride_email_settings(**kwargs):
        # Create and validate new `Settings` object
        _original_settings = Inject(get_email_settings)
        _data = _original_settings.model_dump()
        _data.update(kwargs)
        _new_settings = EmailSettings(**_data)

        def _patched_get_email_settings():
            return _new_settings

        Inject.override(get_email_settings, _patched_get_email_settings)

    try:
        yield _overrride_email_settings

    finally:
        # Restore initial configuration
        if original_dependency is None:
            if get_email_settings in Inject._dependencies.keys():
                Inject._dependencies.pop(get_email_settings)
        else:
            Inject._dependencies[get_email_settings] = original_dependency


@pytest.fixture(scope="function")
def override_oauth_settings_factory():
    """
    Returns a function that can be used to override email settings.
    """

    original_dependency = Inject._dependencies.get(get_oauth_settings, None)

    def _overrride_oauth_settings(**kwargs):
        # Create and validate new `Settings` object
        _original_settings = Inject(get_oauth_settings)
        _data = _original_settings.model_dump()
        _data.update(kwargs)
        _new_settings = OAuthSettings(**_data)

        def _patched_get_oauth_settings():
            return _new_settings

        Inject.override(get_oauth_settings, _patched_get_oauth_settings)

    try:
        yield _overrride_oauth_settings

    finally:
        # Restore initial configuration
        if original_dependency is None:
            if get_oauth_settings in Inject._dependencies.keys():
                Inject._dependencies.pop(get_oauth_settings)
        else:
            Inject._dependencies[get_oauth_settings] = original_dependency


@pytest.fixture(scope="function")
async def db_engines():
    """
    Setup engines and then dispose of them

    Calling both the sync and async set methods guarantees that both engines
    are created. This was needed for our Postgresql-based CI in the past, due to
    the presence of Enums. See
    https://github.com/fractal-analytics-platform/fractal-server/pull/934#issuecomment-1782842865
    https://docs.sqlalchemy.org/en/14/dialects/postgresql.html#prepared-statement-cache
    """
    DB.set_sync_db()
    DB.set_async_db()

    engine = DB.engine_sync()
    engine_async = DB.engine_async()

    yield (engine, engine_async)

    engine.dispose()
    await engine_async.dispose()


@pytest.fixture(scope="function")
async def db_create_tables(db_engines):
    """
    Create tables and then drop them.
    """
    engine, engine_async = db_engines
    metadata = Base.metadata
    metadata.create_all(engine)
    yield
    metadata.drop_all(engine)


@pytest.fixture
async def db(db_create_tables):
    async for session in get_async_db():
        yield session


@pytest.fixture
async def db_sync(db_create_tables):
    with next(get_sync_db()) as session:
        yield session


@pytest.fixture
def app() -> Generator[FastAPI, Any]:
    app = FastAPI()
    app.state.jobs = []
    app.state.fractal_ssh_list = None
    app.add_exception_handler(
        HTTPExceptionWithData,
        handler=data_exception_handler,
    )
    yield app


@pytest.fixture
def register_routers(app):
    from fractal_server.main import collect_routers

    collect_routers(app)


@pytest.fixture
async def client(
    app: FastAPI, register_routers, db_create_tables
) -> AsyncGenerator[AsyncClient, Any]:
    async with (
        AsyncClient(
            base_url="http://test", transport=ASGITransport(app=app)
        ) as client,
        LifespanManager(app),
    ):
        yield client


@pytest.fixture
async def registered_client(  # FIXME maybe remove?
    app: FastAPI, register_routers, db_create_tables
) -> AsyncGenerator[AsyncClient, Any]:
    EMAIL = "test@test.com"
    PWD = "12345"
    await _create_first_user(
        email=EMAIL,
        password=PWD,
        is_superuser=False,
        project_dir=PROJECT_DIR_PLACEHOLDER,
    )

    async with (
        AsyncClient(
            base_url="http://test", transport=ASGITransport(app=app)
        ) as client,
        LifespanManager(app),
    ):
        data_login = dict(
            username=EMAIL,
            password=PWD,
        )
        res = await client.post("auth/token/login/", data=data_login)
        token = res.json()["access_token"]
        client.headers["Authorization"] = f"Bearer {token}"
        yield client


@pytest.fixture
async def registered_superuser_client(
    app: FastAPI, register_routers, db_create_tables, local_resource_profile_db
) -> AsyncGenerator[AsyncClient, Any]:
    EMAIL = "some-admin@example.org"
    PWD = "some-admin-password"
    resouce, profile = local_resource_profile_db
    await _create_first_user(
        email=EMAIL,
        password=PWD,
        is_superuser=True,
        project_dir=PROJECT_DIR_PLACEHOLDER,
        profile_id=profile.id,
    )
    async with (
        AsyncClient(
            base_url="http://test", transport=ASGITransport(app=app)
        ) as client,
        LifespanManager(app),
    ):
        data_login = dict(username=EMAIL, password=PWD)
        res = await client.post("auth/token/login/", data=data_login)
        token = res.json()["access_token"]
        client.headers["Authorization"] = f"Bearer {token}"
        yield client


@pytest.fixture
async def default_user_group(db: AsyncSession) -> UserGroup | None:
    settings = Inject(get_settings)
    if settings.FRACTAL_DEFAULT_GROUP_NAME is None:
        return None
    else:
        stm = select(UserGroup).where(
            UserGroup.name == settings.FRACTAL_DEFAULT_GROUP_NAME
        )
        res = await db.execute(stm)
        default_user_group = res.scalars().one_or_none()
        if default_user_group is None:
            default_user_group = UserGroup(
                name=settings.FRACTAL_DEFAULT_GROUP_NAME
            )
            db.add(default_user_group)
            await db.commit()
            await db.refresh(default_user_group)
        return default_user_group


@pytest.fixture
async def MockCurrentUser(
    app: FastAPI, db, default_user_group: UserGroup | None
):
    from fractal_server.app.routes.auth import current_superuser_act
    from fractal_server.app.routes.auth import current_user_act
    from fractal_server.app.routes.auth import current_user_act_ver
    from fractal_server.app.routes.auth import get_api_guest
    from fractal_server.app.routes.auth import get_api_user

    def _new_mail():
        return f"{time.perf_counter_ns()}@example.org"

    class _MockCurrentUser:
        """
        Context managed user override
        """

        def __init__(
            self,
            *,
            user_id: int | None = None,
            user_email: str | None = None,
            profile_id: int | None = None,
            is_superuser: bool | None = None,
            is_verified: bool | None = None,
            is_guest: bool | None = None,
            project_dirs: list[str] | None = None,
            slurm_accounts: list[str] | None = None,
            # ---
            debug: bool = False,
        ):
            self.user_id = user_id
            self.user_email = user_email
            self.profile_id = profile_id
            self.is_superuser = is_superuser
            self.is_verified = is_verified
            self.is_guest = is_guest
            self.project_dirs = project_dirs
            self.slurm_accounts = slurm_accounts
            # ---
            self.previous_deps = {}
            self.debug = debug

        async def __aenter__(self):
            if self.user_id is not None:
                # (1) Look for existing user, by ID
                db_user = await db.get(
                    UserOAuth,
                    self.user_id,
                    populate_existing=True,
                )
                if self.debug:
                    debug("FOUND USER", db_user)
                if db_user is None:
                    raise RuntimeError(
                        "[MockCurrentUser] "
                        f"User with user_id={self.user_id} doesn't exist"
                    )
                provided_kwargs = {
                    key: getattr(self, key)
                    for key in [
                        "user_email",
                        "profile_id",
                        "is_superuser",
                        "is_verified",
                        "is_guest",
                        "project_dirs",
                        "slurm_accounts",
                    ]
                    if getattr(self, key) is not None
                }
                if provided_kwargs:
                    raise RuntimeError(
                        "[MockCurrentUser] "
                        f"Cannot provde {list(provided_kwargs.keys())} "
                        "while also providing `user_id`."
                    )
                self.user = db_user
            else:
                # (2) Create new user

                user_kwargs = dict(
                    email=self.user_email or _new_mail(),
                    hashed_password="fake_hashed_password",
                    is_active=True,
                    is_superuser=self.is_superuser
                    if self.is_superuser is not None
                    else False,
                    is_verified=self.is_verified
                    if self.is_verified is not None
                    else True,
                    is_guest=self.is_guest
                    if self.is_guest is not None
                    else False,
                    project_dirs=self.project_dirs or [PROJECT_DIR_PLACEHOLDER],
                    slurm_accounts=self.slurm_accounts or [],
                )

                # (2/a) Handle resource and profile
                if self.profile_id is None:
                    res = await db.execute(select(Profile))
                    profile = res.scalars().first()
                    if profile is None:
                        resource = Resource(
                            name="Local resource",
                            type=ResourceType.LOCAL,
                            jobs_local_dir="/jobs_local_dir",
                            tasks_local_dir="/tasks_local_dir",
                            jobs_runner_config={"parallel_tasks_per_job": 1},
                            tasks_python_config={
                                "default_version": "3.0",
                                "versions": {"3.0": "/fake/python3.0"},
                            },
                            tasks_pixi_config={},
                            jobs_poll_interval=0,
                        )
                        db.add(resource)
                        await db.commit()
                        await db.refresh(resource)
                        db.expunge(resource)
                        profile = Profile(
                            username="fake-username",
                            resource_id=resource.id,
                            name="local_resource_profile_objects",
                            resource_type=ResourceType.LOCAL,
                        )
                        db.add(profile)
                        await db.commit()
                        await db.refresh(profile)
                        db.expunge(profile)
                    user_kwargs["profile_id"] = profile.id
                else:
                    user_kwargs["profile_id"] = self.profile_id

                # Create new user
                self.user = UserOAuth(**user_kwargs)
                db.add(self.user)
                await db.commit()
                await db.refresh(self.user)

                if self.debug:
                    debug("CREATED USER", self.user)
                if default_user_group is not None:
                    db.add(
                        LinkUserGroup(
                            user_id=self.user.id,
                            group_id=default_user_group.id,
                        )
                    )
                    await db.commit()
                    if self.debug:
                        debug(
                            f"Created link between user_id={self.user.id} and "
                            f"group_id={default_user_group.id}."
                        )

            # Removing objects from test db session, so that we can operate
            # on them from other sessions
            db.expunge(self.user)

            # Find out which dependencies should be overridden, and store their
            # pre-override value
            if self.user.is_active:
                dep = current_user_act
                self.previous_deps[dep] = app.dependency_overrides.get(
                    dep, None
                )
                if self.debug:
                    debug(f"Override {current_user_act}.")

            if self.user.is_active and self.user.is_verified:
                dep = current_user_act_ver
                self.previous_deps[dep] = app.dependency_overrides.get(
                    dep, None
                )
                if self.debug:
                    debug(f"Override {current_user_act_ver}.")

            if (
                self.user.is_active
                and self.user.is_verified
                and self.user.profile_id is not None
            ):
                dep = get_api_guest
                if self.debug:
                    debug(f"Override {get_api_guest}.")
                self.previous_deps[dep] = app.dependency_overrides.get(
                    dep, None
                )

            if (
                self.user.is_active
                and self.user.is_verified
                and self.user.profile_id is not None
                and self.is_guest is False
            ):
                dep = get_api_user
                if self.debug:
                    debug(f"Override {get_api_user}.")
                self.previous_deps[dep] = app.dependency_overrides.get(
                    dep, None
                )

            if self.user.is_active and self.user.is_superuser:
                dep = current_superuser_act
                if self.debug:
                    debug(f"Override {current_superuser_act}.")
                self.previous_deps[dep] = app.dependency_overrides.get(
                    dep, None
                )

            # Override dependencies in the FastAPI app
            for _dep in self.previous_deps.keys():
                app.dependency_overrides[_dep] = lambda: self.user

            return self.user

        async def __aexit__(self, *args, **kwargs):
            # Reset overridden dependencies to the original ones
            for _dep, previous_dep in self.previous_deps.items():
                if previous_dep is not None:
                    app.dependency_overrides[_dep] = previous_dep

    return _MockCurrentUser


@pytest.fixture(scope="function")
async def first_user(
    db: AsyncSession,
    default_user_group: UserGroup | None,
    local_resource_profile_db,
):
    """
    Make sure that at least one user exists.
    """
    resource, profile = local_resource_profile_db
    res = await db.execute(select(UserOAuth).order_by(UserOAuth.id))
    user = res.scalars().first()
    if user is None:
        user = UserOAuth(
            email="example@example.org",
            hashed_password="fake_password",
            is_active=True,
            is_verified=True,
            profile_id=profile.id,
            project_dirs=["/fake"],
        )
        db.add(user)
        await db.commit()
        db.expunge(user)

        if default_user_group is not None:
            db.add(
                LinkUserGroup(user_id=user.id, group_id=default_user_group.id)
            )
            await db.commit()

    return user


@pytest.fixture
async def user_group_factory(db: AsyncSession):
    """
    Insert UserGroup in db and link it to a UserOAuth
    """

    async def __user_group_factory(
        group_name: str,
        user_id: int,
        *other_users_id: list[int],
        db: AsyncSession = db,
    ):
        user_group = UserGroup(name=group_name)
        db.add(user_group)
        await db.commit()
        await db.refresh(user_group)

        db.add(LinkUserGroup(user_id=user_id, group_id=user_group.id))
        for other_user_id in other_users_id:
            db.add(LinkUserGroup(user_id=other_user_id, group_id=user_group.id))

        await db.commit()
        await db.refresh(user_group)

        return user_group

    return __user_group_factory
