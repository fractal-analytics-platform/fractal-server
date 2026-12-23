from unittest.mock import MagicMock

import pytest

from fractal_server.app.models import orm_model_to_dict
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.app.schemas.v2 import ValidProfileSlurmRest
from fractal_server.app.schemas.v2 import ValidResourceSlurmRest
from fractal_server.app.schemas.v2.resource import cast_serialize_resource
from fractal_server.runner.config import SlurmRestConfig
from fractal_server.runner.exceptions import JobExecutionError
from fractal_server.runner.executors.slurm_rest import runner as runner_module
from fractal_server.runner.executors.slurm_rest.client import SlurmRestError
from fractal_server.runner.executors.slurm_rest.runner import STATUS_PLACEHOLDER
from fractal_server.runner.executors.slurm_rest.runner import SlurmRestRunner
from fractal_server.runner.executors.slurm_rest.token import SlurmTokenError
from fractal_server.runner.v2.submit_workflow import _get_process_workflow
from fractal_server.ssh._fabric import FractalSSHCommandError
from fractal_server.string_tools import validate_cmd


def test_slurm_rest_resource_schema(slurm_ssh_resource_profile_fake_objects):
    resource, profile = slurm_ssh_resource_profile_fake_objects
    ssh_data = orm_model_to_dict(resource, exclude={"id", "timestamp_created"})
    ssh_runner_config = ssh_data["jobs_runner_config"]

    def _data(**rest) -> dict:
        return ssh_data | dict(
            type=ResourceType.SLURM_REST,
            jobs_runner_config=ssh_runner_config | dict(rest=rest),
        )

    data = _data(url="https://example.org/", api_version="v0.0.44")
    rest = ValidResourceSlurmRest(**data).jobs_runner_config.rest
    assert rest == SlurmRestConfig(
        url="https://example.org", api_version="v0.0.44"
    )
    assert rest.ca_bundle is None
    assert cast_serialize_resource(data)["jobs_runner_config"]["rest"] == dict(
        url="https://example.org", api_version="v0.0.44", ca_bundle=None
    )
    ValidProfileSlurmRest(
        **(
            orm_model_to_dict(profile)
            | dict(resource_type=ResourceType.SLURM_REST)
        )
    )

    for url in ("http://example.org", "example.org", ""):
        with pytest.raises(ValueError):
            ValidResourceSlurmRest(**_data(url=url, api_version="v0.0.44"))
    with pytest.raises(ValueError, match="rest"):
        ValidResourceSlurmRest(
            **(data | dict(jobs_runner_config=ssh_runner_config))
        )

    # `api_version` is required, and must be supported
    with pytest.raises(ValueError, match="api_version"):
        ValidResourceSlurmRest(**_data(url="https://a.b"))
    for api_version in ("v0.0.39", "0.0.44"):
        with pytest.raises(ValueError):
            ValidResourceSlurmRest(
                **_data(url="https://a.b", api_version=api_version)
            )

    # The `rest` key is only valid for `slurm_rest` resources
    with pytest.raises(ValueError):
        cast_serialize_resource(data | dict(type=ResourceType.SLURM_SSH))


class _FakeStatesClient:
    """
    `get_job_states` raises the queued exceptions, then returns `states`.
    """

    def __init__(self, errors: list[Exception], states: dict[str, str]):
        self.errors = errors
        self.states = states

    def get_job_states(self) -> dict[str, str]:
        if self.errors:
            raise self.errors.pop(0)
        return self.states


def _runner_with_client(client: _FakeStatesClient) -> SlurmRestRunner:
    runner = SlurmRestRunner.__new__(SlurmRestRunner)
    runner.rest_client = client
    return runner


@pytest.mark.parametrize(
    "error",
    [
        SlurmTokenError("log in again"),
        SlurmRestError("GET /jobs -> HTTP 500"),
    ],
)
def test_run_squeue_failed_queries_keep_jobs_active(error):
    """
    Failed status queries (no valid token, or `slurmrestd` unreachable or
    failing) never mark jobs as completed, with no limit on their number,
    and the job states are used again as soon as a query succeeds.
    """
    n_errors = 100
    runner = _runner_with_client(
        _FakeStatesClient(
            errors=[error] * n_errors,
            states={"1": "RUNNING", "2": "COMPLETED"},
        )
    )
    for _ in range(n_errors):
        assert runner._get_finished_jobs(job_ids=["1", "2"]) == set()
    assert runner._get_finished_jobs(job_ids=["1", "2"]) == {"2"}
    assert runner.run_squeue(job_ids=[]) == ""


def test_run_squeue_missing_jobs_are_finished():
    """
    Jobs not listed by `GET /jobs` (e.g. finished for longer than `MinJobAge`)
    are omitted, and then treated as finished, as with `squeue`.
    """
    runner = _runner_with_client(
        _FakeStatesClient(errors=[], states={"1": "RUNNING", "3": "PENDING"})
    )
    assert runner.run_squeue(job_ids=["1", "2"]) == "1 RUNNING"
    assert runner._get_finished_jobs(job_ids=["1", "2"]) == {"2"}


class _FakeListClient:
    def __init__(
        self,
        accounting_jobs: list[dict],
        jobs: list[dict],
        api_version: str = "v0.0.44",
    ):
        self.accounting_jobs = accounting_jobs
        self.jobs = jobs
        self.api_version = api_version
        self.start_times = []

    def list_accounting_jobs(self, *, start_time: int) -> list[dict]:
        self.start_times.append(start_time)
        return self.accounting_jobs

    def list_jobs(self) -> list[dict]:
        return self.jobs


def test_list_existing_slurm_jobs(tmp_path):
    """
    SLURM jobs of the Fractal job come from `/slurmdb/jobs` and `/jobs`
    (whose current state wins), identified by their stdout path.
    """
    root = tmp_path / "user"

    def _stdout(subfolder: str, prefix: str) -> str:
        return (root / subfolder / f"{prefix}-slurm-%j.out").as_posix()

    client = _FakeListClient(
        accounting_jobs=[
            # Finished more than `MinJobAge` ago: only in accounting
            dict(
                job_id=1,
                state=dict(current=["COMPLETED"]),
                stdout=_stdout("1_task", "par-000000"),
            ),
            dict(
                job_id=2,
                state=dict(current=["RUNNING"]),
                stdout=_stdout("1_task", "par-000001"),
            ),
            # Another Fractal job
            dict(
                job_id=3,
                state=dict(current=["RUNNING"]),
                stdout="/other/1_task/par-000000-slurm-%j.out",
            ),
        ],
        jobs=[
            dict(
                job_id=2,
                job_state=["COMPLETED", "COMPLETING"],
                standard_output=_stdout("1_task", "par-000001"),
            ),
            # Not yet in accounting; `%j` expanded (API <= v0.0.42)
            dict(
                job_id=4,
                job_state=["PENDING"],
                standard_output=(
                    root / "1_task" / "non_par-slurm-4.out"
                ).as_posix(),
            ),
            dict(job_id=5, job_state=["RUNNING"], standard_output=None),
        ],
    )
    runner = _runner_with_client(client)
    runner.root_dir_remote = root
    found = runner._list_existing_slurm_jobs(since=100)
    assert client.start_times == [100]
    assert [
        (job.slurm_job_id, job.state, job.subfolder, job.prefix)
        for job in found
    ] == [
        ("1", "COMPLETED", "1_task", "par-000000"),
        ("2", "COMPLETING", "1_task", "par-000001"),
        ("4", "PENDING", "1_task", "non_par"),
    ]


def test_list_existing_slurm_jobs_v0_0_40(tmp_path):
    """
    With API v0.0.40 (no `stdout` in accounting), jobs that finished more
    than `MinJobAge` ago are found by their stdout file.
    """
    root = tmp_path / "user"
    client = _FakeListClient(
        accounting_jobs=[
            dict(job_id=1, state=dict(current=["COMPLETED"])),
            dict(job_id=2, state=dict(current=["RUNNING"])),
        ],
        jobs=[
            dict(
                job_id=2,
                job_state=["RUNNING"],
                standard_output=f"{root}/1_task/par-000001-slurm-2.out",
            ),
        ],
        api_version="v0.0.40",
    )
    runner = _runner_with_client(client)
    runner.root_dir_remote = root
    runner.fractal_ssh = MagicMock()
    runner.fractal_ssh.run_command.return_value = (
        f"{root}/1_task/par-000000-slurm-1.out\n"
        f"{root}/1_task/par-000001-slurm-2.out\n"
        # Not written by a SLURM job
        f"{root}/1_task/par-000002-slurm-x.out\n"
    )
    found = runner._list_existing_slurm_jobs(since=100)
    kwargs = runner.fractal_ssh.run_command.call_args.kwargs
    # Same check as in `FractalSSH.run_command`
    validate_cmd(kwargs["cmd"], allow_char=kwargs["allow_char"])
    assert [
        (job.slurm_job_id, job.state, job.subfolder, job.prefix)
        for job in found
    ] == [
        ("1", "UNKNOWN", "1_task", "par-000000"),
        ("2", "RUNNING", "1_task", "par-000001"),
    ]


def test_run_squeue_logs_once(monkeypatch):
    """
    While waiting for a login or for `slurmrestd` (possibly for days), a
    warning at every poll (every few seconds) would flood the server logs:
    only the start and the end of each problem are logged.
    """
    logger = MagicMock()
    monkeypatch.setattr(runner_module, "logger", logger)
    runner = _runner_with_client(
        _FakeStatesClient(
            errors=[SlurmRestError("down")] * 3
            + [SlurmTokenError("log in again")] * 3,
            states={"1": "RUNNING"},
        )
    )
    for _ in range(6):
        assert runner.run_squeue(job_ids=["1"]) == f"1 {STATUS_PLACEHOLDER}"
    assert runner.run_squeue(job_ids=["1"]) == "1 RUNNING"
    messages = [
        call.args[0]
        for call in logger.warning.call_args_list + logger.info.call_args_list
    ]
    assert sum("Cannot query SLURM job states" in m for m in messages) == 1
    assert sum("No valid SLURM token" in m for m in messages) == 1
    assert sum("available again" in m for m in messages) == 1


class _FakeCancelClient:
    def __init__(self, failing: set[str]):
        self.failing = failing
        self.cancelled: list[str] = []

    def cancel_job(self, job_id: str) -> None:
        self.cancelled.append(job_id)
        if job_id in self.failing:
            raise SlurmRestError(f"DELETE /job/{job_id} -> HTTP 500")


def test_scancel_jobs():
    """
    One cancel request per SLURM job; a failure does not stop the others.
    """
    runner = SlurmRestRunner.__new__(SlurmRestRunner)
    runner.rest_client = _FakeCancelClient(failing={"12"})
    runner.jobs = {"11": None, "12": None, "13": None}
    assert runner.scancel_jobs() == ["11", "12", "13"]
    assert runner.rest_client.cancelled == ["11", "12", "13"]

    runner.jobs = {}
    assert runner.scancel_jobs() == []


class _FakeDownClient:
    """
    No valid token, or `slurmrestd` down: every request fails.
    """

    def __init__(self):
        self.requests: list[str] = []

    def get_job_states(self) -> dict[str, str]:
        self.requests.append("GET /jobs")
        raise SlurmTokenError("log in again")

    def cancel_job(self, job_id: str) -> None:
        self.requests.append(f"DELETE /job/{job_id}")
        raise SlurmTokenError("log in again")


def test_stop_while_requests_fail(tmp_path, monkeypatch):
    """
    Stopping a job while SLURM jobs can be neither polled nor cancelled: the
    jobs stay tracked, and polling and cancellation are retried once per
    `poll_interval`, not in a busy loop. The cancel failure is logged as an
    error once, not at every retry.
    """
    sleeps = []
    monkeypatch.setattr(runner_module.time, "sleep", sleeps.append)
    rest_logger = MagicMock()
    monkeypatch.setattr(runner_module, "logger", rest_logger)
    runner = SlurmRestRunner.__new__(SlurmRestRunner)
    runner.rest_client = _FakeDownClient()
    runner.jobs = {"1": None}
    runner.poll_interval = 5
    runner.poll_interval_internal = 0.5
    runner.shutdown_file = tmp_path / "shutdown"
    runner.shutdown_file.touch()

    # Same steps as the retrieval loop of `submit` and `multisubmit`
    for _ in range(3):
        assert runner._get_finished_jobs(job_ids=runner.job_ids) == set()
        assert runner.wait_and_check_shutdown() == ["1"]
    assert runner.job_ids == ["1"]
    assert runner.rest_client.requests == ["GET /jobs", "DELETE /job/1"] * 3
    assert sleeps == [5, 5, 5]
    assert rest_logger.error.call_count == 1

    # Cancellation is possible again
    runner.rest_client = _FakeCancelClient(failing=set())
    assert runner.wait_and_check_shutdown() == ["1"]
    assert runner.rest_client.cancelled == ["1"]
    assert sleeps == [5, 5, 5, 5]
    assert not runner._cancel_failed


class _FakeSSH:
    def __init__(self, output: str | Exception):
        self.output = output
        self.commands = []

    def run_command(self, *, cmd: str) -> str:
        self.commands.append(cmd)
        if isinstance(self.output, Exception):
            raise self.output
        return self.output


def test_get_slurm_home():
    """
    The SLURM user (the SSO `sub`) is quoted, and must exist on the cluster.
    """
    runner = SlurmRestRunner.__new__(SlurmRestRunner)
    runner.slurm_username = "a b;c"
    runner.fractal_ssh = _FakeSSH("a b;c:x:1:2::/home/x:/bin/bash\n")
    runner._get_slurm_home()
    assert runner.fractal_ssh.commands == ["getent passwd 'a b;c'"]

    for output in (FractalSSHCommandError("exit code 2"), ""):
        runner.fractal_ssh = _FakeSSH(output)
        with pytest.raises(JobExecutionError) as exc_info:
            runner._get_slurm_home()
        assert "unknown on the cluster" in exc_info.value.assemble_error()


class _FakePingClient:
    base_url = "https://example.org/slurm/v0.0.44"

    def __init__(self, error: Exception | None, **kwargs):
        self.error = error
        self.kwargs = kwargs

    def ping(self) -> None:
        if self.error is not None:
            raise self.error


class _FakeTokenProvider:
    slurm_username = "alice"

    def get_token(self, force_refresh: bool = False) -> str:
        return "token"


@pytest.mark.parametrize(
    "provider_error,ping_error,expected_message",
    [
        # E.g. no SSO account
        (SlurmTokenError("No SSO account"), None, "No SSO account"),
        # E.g. refresh refused, at the first request
        (None, SlurmTokenError("log in again"), "log in again"),
        (
            None,
            SlurmRestError("GET /ping -> HTTP 502: []", status=502),
            "Cannot reach slurmrestd at https://example.org "
            "(GET /ping -> HTTP 502: [])",
        ),
    ],
)
def test_init_rest_client(
    monkeypatch, provider_error, ping_error, expected_message
):
    """
    Token and `slurmrestd` errors at runner start become job errors (with a
    hint), not tracebacks.
    """

    def _get_token_provider(**kwargs):
        if provider_error is not None:
            raise provider_error
        return _FakeTokenProvider()

    monkeypatch.setattr(
        runner_module, "get_token_provider", _get_token_provider
    )
    monkeypatch.setattr(
        runner_module,
        "SlurmRestClient",
        lambda **kwargs: _FakePingClient(ping_error, **kwargs),
    )
    rest_config = SlurmRestConfig(
        url="https://example.org", api_version="v0.0.42", ca_bundle="/ca.pem"
    )
    kwargs = dict(resource_name="rest", user_id=1)
    runner = SlurmRestRunner.__new__(SlurmRestRunner)
    with pytest.raises(JobExecutionError) as exc_info:
        runner._init_rest_client(rest_config=rest_config, **kwargs)
    assert expected_message in exc_info.value.assemble_error()


def test_init_rest_client_no_api_version_served(monkeypatch):
    """
    If `slurmrestd` serves none of the supported API versions (e.g. a wrong
    URL), the job error points to `rest.url`. The case with some versions
    served is covered by `test_rest_api_version_not_served`.
    """

    monkeypatch.setattr(
        runner_module, "get_token_provider", lambda **_: _FakeTokenProvider()
    )
    monkeypatch.setattr(runner_module, "served_api_versions", lambda **_: [])
    monkeypatch.setattr(
        runner_module,
        "SlurmRestClient",
        lambda **kwargs: _FakePingClient(
            SlurmRestError("GET /ping -> HTTP 404: []", status=404), **kwargs
        ),
    )
    runner = SlurmRestRunner.__new__(SlurmRestRunner)
    with pytest.raises(JobExecutionError) as exc_info:
        runner._init_rest_client(
            rest_config=SlurmRestConfig(
                url="https://example.org", api_version="v0.0.45"
            ),
            resource_name="rest",
            user_id=1,
        )
    message = exc_info.value.assemble_error()
    assert (
        "slurmrestd at https://example.org does not serve API version "
        "'v0.0.45' (GET /ping -> HTTP 404)."
    ) in message
    assert (
        "Hint: check `jobs_runner_config.rest.url` of resource 'rest'"
    ) in message

    def _token_error(**_):
        raise SlurmTokenError("log in again")

    monkeypatch.setattr(runner_module, "served_api_versions", _token_error)
    with pytest.raises(JobExecutionError) as exc_info:
        runner._init_rest_client(
            rest_config=SlurmRestConfig(
                url="https://example.org", api_version="v0.0.45"
            ),
            resource_name="rest",
            user_id=1,
        )
    assert "log in again" in exc_info.value.assemble_error()


def test_get_process_workflow_unknown():
    with pytest.raises(ValueError, match="Unknown resource type"):
        _get_process_workflow("invalid")
