import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from itertools import chain

from fastapi import FastAPI
from fastapi import Request
from sqlalchemy import func
from sqlalchemy import select
from starlette.responses import JSONResponse
from starlette.types import Message
from starlette.types import Receive
from starlette.types import Scope
from starlette.types import Send

from fractal_server import __VERSION__
from fractal_server.app.db import DB
from fractal_server.app.models import JobV2
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.app.schemas.v2 import is_ssh_resource_type
from fractal_server.exceptions import HTTPExceptionWithData

from .app.routes.aux._runner import _backend_supports_shutdown
from .app.shutdown import cleanup_after_shutdown
from .config import get_db_settings
from .config import get_email_settings
from .config import get_settings
from .logger import _load_logging_config
from .logger import close_logger
from .logger import config_uvicorn_loggers
from .logger import get_logger
from .logger import reset_logger_handlers
from .logger import set_logger
from .syringe import Inject
from .utils import SERVER_START_ENV_VAR
from .utils import get_server_start


async def _check_submitted_jobs(logger_name: str) -> None:
    """
    Emit a warning if there are submitted jobs.
    """
    _logger = get_logger(logger_name=logger_name)
    try:
        stm = select(func.count(JobV2.id)).where(
            JobV2.status == JobStatusType.SUBMITTED
        )
        async for db in DB.get_async_db():
            res = await db.execute(stm)
            num_jobs = res.scalar_one()
        if num_jobs > 0:
            _logger.warning(
                f"There are {num_jobs} submitted job(s) at startup."
            )
    except Exception as e:
        _error = str(e).splitlines()[0]
        _logger.warning(
            "Unexpected error in `_check_submitted_jobs`, "
            "is the database reachable? "
            f"Original error: {_error}"
        )


def collect_routers(app: FastAPI) -> None:
    """
    Register the routers to the application

    Args:
        app:
            The application to register the routers to.
    """
    from .app.routes.admin.v2 import router_admin
    from .app.routes.api import router_api
    from .app.routes.api.v2 import router_api as router_api_v2
    from .app.routes.auth.router import router_auth

    app.include_router(router_api, prefix="/api")
    app.include_router(router_api_v2, prefix="/api/v2")
    app.include_router(router_admin, prefix="/admin/v2", tags=["Admin area"])
    app.include_router(router_auth, prefix="/auth", tags=["Authentication"])


def check_settings(logger_name: str) -> None:
    """
    Check and register the settings

    Verify the consistency of the settings, in particular that required
    variables are set.

    Raises:
        ValidationError: If the configuration is invalid.
    """
    settings = Inject(get_settings)
    db_settings = Inject(get_db_settings)
    email_settings = Inject(get_email_settings)
    logger = get_logger(logger_name)
    logger.debug("Fractal Settings:")
    for key, value in chain(
        db_settings.model_dump().items(),
        settings.model_dump().items(),
        email_settings.model_dump().items(),
    ):
        if any(s in key.upper() for s in ["PASSWORD", "SECRET", "KEY"]):
            value = "*****"
        logger.debug(f"  {key}: {value}")
    close_logger(logger)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.jobs = []
    logger_name = "lifespan.startup"
    logger_startup = set_logger(logger_name=logger_name)
    logger_startup.info(f"START (fractal-server {__VERSION__})")
    # Set by the gunicorn master if it loaded `fractal_server.gunicorn_fractal`
    server_start_is_shared = SERVER_START_ENV_VAR in os.environ
    # Without gunicorn, the server start is set here, not at the first use
    logger_startup.info(f"Server start: {get_server_start().isoformat()}")
    check_settings(logger_name=logger_name)
    settings = Inject(get_settings)

    if is_ssh_resource_type(settings.FRACTAL_RUNNER_BACKEND):
        from fractal_server.ssh._fabric import FractalSSHList

        app.state.fractal_ssh_list = FractalSSHList()

        logger_startup.info(
            "Added empty FractalSSHList to app.state "
            f"(id={id(app.state.fractal_ssh_list)})."
        )
    else:
        app.state.fractal_ssh_list = None

    await _check_submitted_jobs(logger_name=logger_name)

    if settings.FRACTAL_RESUME_JOBS_ON_STARTUP == "true":
        if server_start_is_shared:
            from fractal_server.app.resume import resume_jobs_on_startup

            resume_jobs_on_startup(app)
        else:
            # Each worker would resume the same jobs
            logger_startup.error(
                "Interrupted jobs are not resumed at startup: the server "
                "start is not shared by all workers (start gunicorn with "
                "`--logger-class "
                "fractal_server.gunicorn_fractal.FractalGunicornLogger`)."
            )

    config_uvicorn_loggers()
    logger_startup.info("END")
    reset_logger_handlers(logger_startup)

    yield

    logger_teardown = set_logger("lifespan.teardown")
    logger_teardown.info("START")

    if is_ssh_resource_type(settings.FRACTAL_RUNNER_BACKEND):
        logger_teardown.info(
            "Close FractalSSH connections "
            f"(current size: {app.state.fractal_ssh_list.size})."
        )

        app.state.fractal_ssh_list.close_all()

    logger_teardown.info(
        f"Current worker with pid {os.getpid()} is shutting down. "
        f"Current jobs: {app.state.jobs=}"
    )
    if (
        _backend_supports_shutdown(settings.FRACTAL_RUNNER_BACKEND)
        and settings.FRACTAL_STOP_SLURM_JOBS_ON_SHUTDOWN == "true"
        # Interrupted jobs are resumed at the next startup instead
        and settings.FRACTAL_RESUME_JOBS_ON_STARTUP == "false"
    ):
        try:
            await cleanup_after_shutdown(
                jobs=app.state.jobs,
                logger_name="fractal_server.lifespan",
            )
        except Exception as e:
            logger_teardown.error(
                "Something went wrong during shutdown phase, "
                "some of running jobs are not shutdown properly. "
                f"Original error: {e}"
            )
    else:
        logger_teardown.info(
            "Skipping shutdown of existing jobs "
            f"(runner: {settings.FRACTAL_RUNNER_BACKEND}, "
            "FRACTAL_STOP_SLURM_JOBS_ON_SHUTDOWN: "
            f"{settings.FRACTAL_STOP_SLURM_JOBS_ON_SHUTDOWN}, "
            "FRACTAL_RESUME_JOBS_ON_STARTUP: "
            f"{settings.FRACTAL_RESUME_JOBS_ON_STARTUP})"
        )

    logger_teardown.info(
        "Database-connection pool status (before disposal): "
        f"{DB.engine_sync().pool.status()}"
    )
    logger_teardown.info("Now dispose of the pool of sync/async engines.")
    DB.engine_sync().dispose()
    await DB.engine_async().dispose()
    logger_teardown.info(
        "Database-connection pool status (after disposal): "
        f"{DB.engine_sync().pool.status()}"
    )

    logger_teardown.info("END")
    reset_logger_handlers(logger_teardown)


slow_response_logger = set_logger("slow-response")


def _endpoint_has_background_task(method: str, path: str) -> bool:
    has_background_task = (method == "POST") and (
        "/job/submit/" in path
        or "/task/collect/pi" in path  # "/pip" and "/pixi"
        or "/task/collect/apptainer/" in path
        or ("/task-group/" in path and "core" not in path)
        or "/resume/job/" in path
    )
    return has_background_task


class SlowResponseMiddleware:
    def __init__(self, app: FastAPI, time_threshold: float) -> None:
        self.app = app
        self.time_threshold = time_threshold

    async def __call__(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        if (
            scope["type"] != "http"  # e.g. `scope["type"] == "lifespan"`
            or _endpoint_has_background_task(scope["method"], scope["path"])
        ):
            await self.app(scope, receive, send)
            return

        # Mutable variable which can be updated from within `send_wrapper`
        context = {"status_code": None}

        async def send_wrapper(message: Message):
            if message["type"] == "http.response.start":
                context["status_code"] = message["status"]
            await send(message)

        # Measure request time
        start_timestamp = datetime.now()
        start_time = time.perf_counter()
        await self.app(scope, receive, send_wrapper)
        stop_time = time.perf_counter()
        request_time = stop_time - start_time

        # Log if process time is too high
        if request_time > self.time_threshold:
            end_timestamp = datetime.now()
            slow_response_logger.warning(
                f"{scope['method']} {scope['route'].path}"
                f"?{scope['query_string'].decode('utf-8')}, "
                f"{context['status_code']}, "
                f"{request_time:.2f}, "
                f"{start_timestamp.isoformat(timespec='milliseconds')}, "
                f"{end_timestamp.isoformat(timespec='milliseconds')}"
            )


def data_exception_handler(
    request: Request,
    exc: HTTPExceptionWithData,
) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail, "data": exc.data},
    )


def start_application() -> FastAPI:
    """
    Create the application, initialise it and collect all available routers.

    Returns:
        app:
            The fully initialised application.
    """
    app = FastAPI(lifespan=lifespan)

    settings = Inject(get_settings)

    # Load logging configuration from JSON
    if settings.LOG_CONFIG_FILE is not None:
        _load_logging_config(settings.LOG_CONFIG_FILE)

    app.add_middleware(
        SlowResponseMiddleware,
        time_threshold=settings.FRACTAL_LONG_REQUEST_TIME,
    )
    app.add_exception_handler(
        HTTPExceptionWithData,
        handler=data_exception_handler,
    )

    collect_routers(app)
    return app


app = start_application()
