import logging
import os
import pwd
import shlex
import subprocess  # nosec
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import ClassVar
from typing import Self
from typing import override

from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.logger import set_logger
from fractal_server.runner.config import JobRunnerConfigSLURM
from fractal_server.runner.exceptions import JobExecutionError
from fractal_server.runner.executors.slurm_common.base_slurm_runner import (
    BaseSlurmRunner,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    ExistingSlurmJob,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    parse_existing_slurm_jobs,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    sacct_list_command,
)
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    squeue_list_command,
)
from fractal_server.runner.executors.slurm_common.slurm_job_task_models import (
    SlurmJob,
)

from ._subprocess_run_as_user import _mkdir_as_user
from ._subprocess_run_as_user import _run_command_as_user

logger = set_logger(__name__)


def _subprocess_run_or_raise(
    full_command: str,
    *,
    env: dict[str, str] | None = None,
    umask: int = -1,
) -> subprocess.CompletedProcess | None:
    try:
        output = subprocess.run(  # nosec
            shlex.split(full_command),
            capture_output=True,
            check=True,
            encoding="utf-8",
            env=env,
            umask=umask,
        )
        return output
    except subprocess.CalledProcessError as e:
        error_msg = (
            f"Submit command `{full_command}` failed. "
            f"Original error:\n{str(e)}\n"
            f"Original stdout:\n{e.stdout}\n"
            f"Original stderr:\n{e.stderr}\n"
        )
        logging.error(error_msg)
        raise JobExecutionError(info=error_msg)


# Environment of the commands in self mode, as `sudo` would reset it: in
# particular, no `SLURM_*` variables (e.g. if fractal-server runs in a SLURM
# job) and no secrets, since `sbatch` exports it to the SLURM jobs
SELF_MODE_ENV_VARS = ("PATH", "SHELL", "LANG", "LANGUAGE", "TZ")
SELF_MODE_ENV_PREFIXES = ("LC_",)
# Umask of the commands in self mode (as the default of `sudo`), since the
# one of the process may change (see `_mkdir_local_folder`)
SELF_MODE_UMASK = 0o022


def _is_current_user(username: str) -> bool:
    """
    Whether `username` is the user running this process (effective UID).
    """
    if not username:
        return False
    try:
        return pwd.getpwnam(username).pw_uid == os.geteuid()
    except KeyError:
        return False


def _self_mode_env() -> dict[str, str]:
    """
    Environment of the commands in self mode: some variables of this
    process, and the user ones (as with `sudo --set-home`).
    """
    env = {
        key: value
        for key, value in os.environ.items()
        if key in SELF_MODE_ENV_VARS or key.startswith(SELF_MODE_ENV_PREFIXES)
    }
    user = pwd.getpwuid(os.geteuid())
    env.update(HOME=user.pw_dir, USER=user.pw_name, LOGNAME=user.pw_name)
    return env


class SlurmSudoRunner(BaseSlurmRunner):
    """
    Runner implementation for a computational `slurm_sudo` resource.

    Commands that must run as the SLURM user (`mkdir`, `sbatch`, `scancel`,
    `cat`, `sacct` and `squeue`) go through `sudo -u`, unless the SLURM user
    is the user who runs fractal-server ("self mode"): then they run
    directly, and no `sudo` permission is needed, with a clean environment
    and a fixed umask (see `SELF_MODE_ENV_VARS` and `SELF_MODE_UMASK`).

    Attributes:
        slurm_user: SLURM user, from `profile.username`.
        self_mode: Whether `slurm_user` is the user who runs fractal-server.
    """

    slurm_user: str
    slurm_account: str | None = None
    self_mode: bool
    supports_resume: ClassVar[bool] = True

    def __init__(
        self,
        *,
        # Common
        root_dir_local: Path,
        root_dir_remote: Path,
        common_script_lines: list[str] | None = None,
        resource: Resource,
        # Specific
        profile: Profile,
        user_cache_dir: str,
        slurm_account: str | None = None,
        fractal_job_id: int,
        resource_id: int,
        adopt_since: int | None = None,
    ) -> None:
        """
        Set parameters that are the same for different Fractal tasks and for
        different SLURM jobs/tasks.
        """

        self.slurm_user = profile.username
        self.self_mode = _is_current_user(self.slurm_user)
        if self.self_mode:
            logger.info(
                f"SLURM user '{self.slurm_user}' runs fractal-server, "
                "commands will run without `sudo`."
            )
        self.shared_config = JobRunnerConfigSLURM(**resource.jobs_runner_config)

        super().__init__(
            slurm_runner_type="sudo",
            root_dir_local=root_dir_local,
            root_dir_remote=root_dir_remote,
            common_script_lines=common_script_lines,
            user_cache_dir=user_cache_dir,
            poll_interval=resource.jobs_poll_interval,
            python_worker_interpreter=resource.jobs_slurm_python_worker,
            slurm_account=slurm_account,
            fractal_job_id=fractal_job_id,
            resource_id=resource_id,
            adopt_since=adopt_since,
        )

    @override
    def _mkdir_local_folder(self: Self, folder: str) -> None:
        if self.self_mode:
            # No need for other users to read it
            Path(folder).mkdir(parents=True)
            return
        original_umask = os.umask(0)
        Path(folder).mkdir(parents=True, mode=0o755)
        os.umask(original_umask)

    @property
    def _command_kwargs(self: Self) -> dict:
        """
        Environment and umask of the commands, in self mode.
        """
        if self.self_mode:
            return dict(env=_self_mode_env(), umask=SELF_MODE_UMASK)
        return {}

    @property
    def _sudo_user(self: Self) -> str | None:
        """
        User to impersonate via `sudo -u`, or `None` in self mode.
        """
        return None if self.self_mode else self.slurm_user

    @override
    def _mkdir_remote_folder(self: Self, folder: str) -> None:
        if self.self_mode:
            _run_command_as_user(
                cmd=f"mkdir -p {folder}", check=True, **self._command_kwargs
            )
        else:
            _mkdir_as_user(folder=folder, user=self.slurm_user)

    def _is_error_skippable(self, error_string: str) -> bool:
        return "no such file or directory" in error_string.lower()

    def _fetch_artifacts_single_job(self: Self, job: SlurmJob) -> None:
        """
        Fetch artifacts for a single SLURM jobs.
        """
        logger.debug(f"[_fetch_artifacts_single_job] {job.slurm_job_id=} START")
        source_target_list = [
            (job.slurm_stdout_remote, job.slurm_stdout_local),
            (job.slurm_stderr_remote, job.slurm_stderr_local),
        ]
        for task in job.tasks:
            source_target_list.extend(
                [
                    (
                        task.output_file_remote,
                        task.output_file_local,
                    ),
                    (
                        task.task_files.log_file_remote,
                        task.task_files.log_file_local,
                    ),
                    (
                        task.task_files.metadiff_file_remote,
                        task.task_files.metadiff_file_local,
                    ),
                ]
            )

        for source, target in source_target_list:
            try:
                res = _run_command_as_user(
                    cmd=f"cat {source}",
                    user=self._sudo_user,
                    check=True,
                    **self._command_kwargs,
                )
                # Write local file
                with open(target, "w") as f:
                    f.write(res.stdout)
                logger.debug(
                    f"[_fetch_artifacts_single_job] Copied {source} into "
                    f"{target}"
                )
            except RuntimeError as e:
                if self._is_error_skippable(str(e)):
                    logger.warning(
                        f"Copying {source} into {target} failed with a "
                        f"skippable error: {str(e)}"
                    )
                else:
                    logger.warning(
                        f"Copying {source} into {target} failed with a "
                        f"non-skippable error: {str(e)}"
                    )
                    raise e
        logger.debug(f"[_fetch_artifacts_single_job] {job.slurm_job_id=} END")

    def _fetch_artifacts(
        self,
        finished_slurm_jobs: list[SlurmJob],
    ) -> None:
        """
        Fetch artifacts for a list of SLURM jobs.
        """
        MAX_NUM_THREADS = 12
        THREAD_NAME_PREFIX = "fetch_artifacts"
        logger.debug(
            "[_fetch_artifacts] START "
            f"({MAX_NUM_THREADS=}, {len(finished_slurm_jobs)=})."
        )
        with ThreadPoolExecutor(
            max_workers=MAX_NUM_THREADS,
            thread_name_prefix=THREAD_NAME_PREFIX,
        ) as executor:
            result_iterator = executor.map(
                self._fetch_artifacts_single_job,
                finished_slurm_jobs,
            )
            # Consume iterator to make sure it raises exceptions if needed
            list(result_iterator)
        logger.debug("[_fetch_artifacts] END.")

    @override
    def _run_local_cmd(self: Self, cmd: str) -> str:
        res = _run_command_as_user(
            cmd=cmd,
            user=None,
            check=True,
        )
        return res.stdout

    @override
    def _run_remote_cmd(self: Self, cmd: str) -> str:
        res = _run_command_as_user(
            cmd=cmd,
            user=self._sudo_user,
            check=True,
            **self._command_kwargs,
        )
        return res.stdout

    @override
    def run_squeue(self: Self, *, job_ids: list[str]) -> str:
        """
        Run `squeue` for a set of SLURM job IDs.
        """

        if len(job_ids) == 0:
            return ""

        job_id_single_str = ",".join([str(j) for j in job_ids])
        cmd = (
            "squeue --noheader --format='%i %T' --states=all "
            f"--jobs {job_id_single_str}"
        )
        res = _subprocess_run_or_raise(cmd, **self._command_kwargs)
        return res.stdout

    @override
    def _list_existing_slurm_jobs(
        self, *, since: int
    ) -> list[ExistingSlurmJob]:
        """
        SLURM jobs of this Fractal job, from `sacct` (also jobs that left the
        queue) and `squeue` (current state), both run as the SLURM user.
        """
        sacct_stdout = self._run_remote_cmd(
            sacct_list_command(user=self.slurm_user, since=since)
        )
        squeue_stdout = self._run_remote_cmd(
            squeue_list_command(user=self.slurm_user)
        )
        return parse_existing_slurm_jobs(
            sacct_stdout=sacct_stdout,
            squeue_stdout=squeue_stdout,
            job_root=self.root_dir_remote.as_posix(),
        )
