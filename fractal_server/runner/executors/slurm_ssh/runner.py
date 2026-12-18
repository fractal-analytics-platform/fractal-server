import time
from pathlib import Path
from typing import ClassVar
from typing import Self
from typing import override

from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.logger import set_logger
from fractal_server.runner.config import JobRunnerConfigSLURM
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
from fractal_server.ssh._fabric import FractalSSH
from fractal_server.ssh._fabric import FractalSSHCommandError
from fractal_server.ssh._fabric import FractalSSHTimeoutError

from .run_subprocess import run_subprocess
from .tar_commands import get_tar_compression_cmd
from .tar_commands import get_tar_extraction_cmd

logger = set_logger(__name__)


class SlurmSSHRunner(BaseSlurmRunner):
    """
    Runner implementation for a computational `slurm_ssh` resource.
    """

    fractal_ssh: FractalSSH
    ssh_username: str
    supports_resume: ClassVar[bool] = True
    # Schema of `resource.jobs_runner_config` (subclasses may extend it)
    shared_config_class: ClassVar[type[JobRunnerConfigSLURM]] = (
        JobRunnerConfigSLURM
    )

    def __init__(
        self,
        *,
        # Common
        root_dir_local: Path,
        root_dir_remote: Path,
        common_script_lines: list[str] | None = None,
        resource: Resource,
        # Specific
        slurm_account: str | None = None,
        profile: Profile,
        user_cache_dir: str,
        fractal_ssh: FractalSSH,
        fractal_job_id: int,
        resource_id: int,
        adopt_since: int | None = None,
    ) -> None:
        """
        Set parameters that are the same for different Fractal tasks and for
        different SLURM jobs/tasks.
        """
        self.fractal_ssh = fractal_ssh
        self.ssh_username = profile.username
        self.shared_config = self.shared_config_class(
            **resource.jobs_runner_config
        )
        logger.warning(self.fractal_ssh)

        # Check SSH connection and try to recover from a closed-socket error
        self.fractal_ssh.check_connection()
        super().__init__(
            slurm_runner_type="ssh",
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
        Path(folder).mkdir(parents=True)

    @override
    def _mkdir_remote_folder(self: Self, folder: str) -> None:
        self.fractal_ssh.mkdir(
            folder=folder,
            parents=True,
        )

    def _fetch_artifacts(
        self,
        finished_slurm_jobs: list[SlurmJob],
    ) -> None:
        """
        Fetch artifacts for a list of SLURM jobs.
        """

        # Check length
        if len(finished_slurm_jobs) == 0:
            logger.debug(f"[_fetch_artifacts] EXIT ({finished_slurm_jobs=}).")
            return None

        t_0 = time.perf_counter()
        logger.debug(f"[_fetch_artifacts] START ({len(finished_slurm_jobs)=}).")

        # Extract `workdir_remote` and `workdir_local`
        self.validate_slurm_jobs_workdirs(finished_slurm_jobs)
        workdir_local = finished_slurm_jobs[0].workdir_local
        workdir_remote = finished_slurm_jobs[0].workdir_remote

        # Define local/remote tarfile paths
        tarfile_path_local = workdir_local.with_suffix(".tar.gz").as_posix()
        tarfile_path_remote = workdir_remote.with_suffix(".tar.gz").as_posix()

        # Create file list
        # NOTE: see issue 2483
        filelist = []
        for _slurm_job in finished_slurm_jobs:
            _single_job_filelist = [
                _slurm_job.slurm_stdout_remote_path.name,
                _slurm_job.slurm_stderr_remote_path.name,
            ]
            for task in _slurm_job.tasks:
                _single_job_filelist.extend(
                    [
                        task.output_file_remote_path.name,
                        task.task_files.log_file_remote_path.name,
                        task.task_files.metadiff_file_remote_path.name,
                    ]
                )
            filelist.extend(_single_job_filelist)
        filelist_string = "\n".join(filelist)
        elapsed = time.perf_counter() - t_0
        logger.debug(
            "[_fetch_artifacts] Created filelist "
            f"({len(filelist)=}, from start: {elapsed=:.3f} s)."
        )

        # Write filelist to file remotely
        tmp_filelist_path = workdir_remote / f"filelist_{time.time()}.txt"
        self.fractal_ssh.write_remote_file(
            path=tmp_filelist_path.as_posix(),
            content=f"{filelist_string}\n",
        )
        elapsed = time.perf_counter() - t_0
        logger.debug(
            f"[_fetch_artifacts] File list written to {tmp_filelist_path} "
            f"(from start: {elapsed=:.3f} s)."
        )

        # Create remote tarfile
        t_0_tar = time.perf_counter()
        tar_command = get_tar_compression_cmd(
            subfolder_path=workdir_remote,
            filelist_path=tmp_filelist_path,
        )
        self.fractal_ssh.run_command(cmd=tar_command)
        t_1_tar = time.perf_counter()
        logger.info(
            f"[_fetch_artifacts] Remote archive {tarfile_path_remote} created"
            f" - elapsed={t_1_tar - t_0_tar:.3f} s"
        )

        # Fetch tarfile
        t_0_get = time.perf_counter()
        self.fractal_ssh.fetch_file(
            remote=tarfile_path_remote,
            local=tarfile_path_local,
        )
        t_1_get = time.perf_counter()
        logger.info(
            "[_fetch_artifacts] Subfolder archive transferred back "
            f"to {tarfile_path_local}"
            f" - elapsed={t_1_get - t_0_get:.3f} s"
        )

        # Extract tarfile locally
        target_dir, cmd_tar = get_tar_extraction_cmd(Path(tarfile_path_local))
        target_dir.mkdir(exist_ok=True)
        run_subprocess(cmd=cmd_tar, logger_name=logger.name)
        Path(tarfile_path_local).unlink(missing_ok=True)

        t_1 = time.perf_counter()
        logger.info(f"[_fetch_artifacts] End - elapsed={t_1 - t_0:.3f} s")

    @override
    def _run_remote_cmd(self: Self, cmd: str) -> str:
        stdout = self.fractal_ssh.run_command(cmd=cmd)
        return stdout

    def _send_many_job_inputs(
        self,
        *,
        workdir_local: Path,
        workdir_remote: Path,
        slurm_jobs: list[SlurmJob] | None = None,
    ) -> None:
        """
        Compress, transfer, and extract a local working directory onto a remote
        host.

        This method creates a temporary `.tar.gz` archive of the given
        `workdir_local`, transfers it to the remote machine via the configured
        SSH connection, extracts it into `workdir_remote`, and removes the
        temporary archive from both local and remote filesystems.

        When adopting (`adopt_since` set), the archive only includes the input
        files of `slurm_jobs`, so that the remote files of adopted SLURM jobs
        (which may still be running) are not overwritten.
        """

        logger.debug("[_send_many_job_inputs] START")

        tar_path_local = workdir_local.with_suffix(".tar.gz")
        tar_name = Path(tar_path_local).name
        tar_path_remote = workdir_remote.parent / tar_name

        filelist_path = None
        if self.adopt_since is not None and slurm_jobs is not None:
            filelist_path = workdir_local.parent / (
                f"{workdir_local.name}-inputs-filelist.txt"
            )
            filelist_path.write_text(
                "".join(
                    f"{name}\n"
                    for name in self._input_file_names(
                        workdir_local=workdir_local, slurm_jobs=slurm_jobs
                    )
                )
            )
        tar_compression_cmd = get_tar_compression_cmd(
            subfolder_path=workdir_local, filelist_path=filelist_path
        )
        _, tar_extraction_cmd = get_tar_extraction_cmd(
            archive_path=tar_path_remote
        )
        rm_tar_cmd = f"rm {tar_path_remote.as_posix()}"

        try:
            run_subprocess(tar_compression_cmd, logger_name=logger.name)
            logger.debug(
                "[_send_many_job_inputs] "
                f"{workdir_local=} compressed to {tar_path_local=}."
            )
            self.fractal_ssh.send_file(
                local=tar_path_local.as_posix(),
                remote=tar_path_remote.as_posix(),
            )
            logger.debug(
                "[_send_many_job_inputs] "
                f"{tar_path_local=} sent via SSH to {tar_path_remote=}."
            )
            self.fractal_ssh.run_command(cmd=tar_extraction_cmd)
            logger.debug(
                "[_send_many_job_inputs] "
                f"{tar_path_remote=} extracted to {workdir_remote=}."
            )
            self.fractal_ssh.run_command(cmd=rm_tar_cmd)
            logger.debug(
                "[_send_many_job_inputs] "
                f"{tar_path_remote=} removed from remote server."
            )
        except Exception as e:
            raise e
        finally:
            Path(tar_path_local).unlink(missing_ok=True)
            logger.debug(f"[_send_many_job_inputs] {tar_path_local=} removed.")
            if filelist_path is not None:
                filelist_path.unlink(missing_ok=True)

        logger.debug("[_send_many_job_inputs] END.")

    @staticmethod
    def _input_file_names(
        *, workdir_local: Path, slurm_jobs: list[SlurmJob]
    ) -> list[str]:
        """
        Paths, relative to `workdir_local`, of the files that
        `_prepare_single_slurm_job` wrote for `slurm_jobs`.
        """
        paths = []
        for slurm_job in slurm_jobs:
            paths.append(slurm_job.slurm_submission_script_local)
            wrapper = Path(slurm_job.slurm_submission_wrapper_local)
            if wrapper.exists():
                paths.append(wrapper)
            for task in slurm_job.tasks:
                paths.append(task.input_file_local)
                paths.append(task.task_files.args_file_local)
        return [
            Path(path).relative_to(workdir_local).as_posix() for path in paths
        ]

    @override
    def _list_existing_slurm_jobs(
        self, *, since: int
    ) -> list[ExistingSlurmJob]:
        """
        SLURM jobs of this Fractal job, from `sacct` (also jobs that left the
        queue) and `squeue` (current state), both run over SSH.
        """
        sacct_stdout = self._run_remote_cmd(
            sacct_list_command(user=self.ssh_username, since=since)
        )
        squeue_stdout = self._run_remote_cmd(
            squeue_list_command(user=self.ssh_username)
        )
        return parse_existing_slurm_jobs(
            sacct_stdout=sacct_stdout,
            squeue_stdout=squeue_stdout,
            job_root=self.root_dir_remote.as_posix(),
        )

    @override
    def run_squeue(self: Self, *, job_ids: list[str]) -> str:
        """
        Run `squeue` for a set of SLURM job IDs.

        Different scenarios:

        1. When `squeue -j` succeeds (with exit code 0), return its stdout.
        2. When `squeue -j` fails (typical example:
           `squeue -j {invalid_job_id}` fails with exit code 1), re-raise.
           The error will be handled upstream.
        3. When the SSH command fails because another thread is keeping the
           lock of the `FractalSSH` object for a long time, mock the standard
           output of the `squeue` command so that it looks like jobs are not
           completed yet.
        4. When the SSH command fails for other reasons, despite a forgiving
           setup (7 connection attempts with base waiting interval of 2
           seconds, with a cumulative timeout of 126 seconds), return an empty
           string. This will be treated upstream as an empty `squeue` output,
           indirectly resulting in marking the job as completed.
        """

        if len(job_ids) == 0:
            return ""

        job_id_single_str = ",".join([str(j) for j in job_ids])
        cmd = (
            "squeue --noheader --format='%i %T' --states=all "
            f"--jobs={job_id_single_str}"
        )

        try:
            stdout = self.fractal_ssh.run_command(
                cmd=cmd,
            )
            return stdout
        except FractalSSHCommandError as e:
            raise e
        except FractalSSHTimeoutError:
            logger.warning(
                "[run_squeue] Could not acquire lock, use stdout placeholder."
            )
            FAKE_STATUS = "FRACTAL_STATUS_PLACEHOLDER"
            placeholder_stdout = "\n".join(
                [f"{job_id} {FAKE_STATUS}" for job_id in job_ids]
            )
            return placeholder_stdout
        except Exception as e:
            logger.error(f"Ignoring `squeue` command failure {e}")
            return ""
