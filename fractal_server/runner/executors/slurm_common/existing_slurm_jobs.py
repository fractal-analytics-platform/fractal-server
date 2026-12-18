"""
SLURM jobs that already exist on the cluster, for the resume of a Fractal job.

They are identified by the stdout path that SLURM stores for each job.
"""

import time

from pydantic import BaseModel

# See `SlurmJob.slurm_stdout_remote_path`; SLURM keeps the `%j` placeholder
STDOUT_SUFFIX = "-slurm-%j.out"


class ExistingSlurmJob(BaseModel):
    """
    A SLURM job of a Fractal job, as found on the cluster.

    Attributes:
        slurm_job_id:
        state: SLURM job state (e.g. `RUNNING`).
        subfolder: Task subfolder of the job (e.g. `1_my_task`).
        prefix: Batch prefix (e.g. `non_par` or `par-000000`).
    """

    slurm_job_id: str
    state: str
    subfolder: str
    prefix: str


def parse_stdout_path(
    stdout: str | None, job_root: str
) -> tuple[str, str] | None:
    """
    Split `{job_root}/{subfolder}/{prefix}-slurm-%j.out` into
    `(subfolder, prefix)`, or return `None` if `stdout` has another form.

    Args:
        stdout: Stdout path of a SLURM job, as stored by SLURM.
        job_root: Remote folder of the Fractal job.
    """
    head = f"{job_root.rstrip('/')}/"
    if (
        not stdout
        or not stdout.startswith(head)
        or not stdout.endswith(STDOUT_SUFFIX)
    ):
        return None
    subfolder, _, prefix = stdout[len(head) : -len(STDOUT_SUFFIX)].partition(
        "/"
    )
    if not subfolder or not prefix or "/" in prefix:
        return None
    return subfolder, prefix


def squeue_list_command(*, user: str) -> str:
    """
    `squeue` command listing the SLURM jobs of `user` (with stdout paths),
    see `parse_existing_slurm_jobs`.

    Args:
        user: SLURM user.
    """
    return (
        "squeue --noheader --states=all "
        f"--user {user} --Format='JobID: ,State: ,STDOUT: '"
    )


def sacct_list_command(*, user: str, since: int, now: int | None = None) -> str:
    """
    `sacct` command listing the SLURM jobs of `user` (with stdout paths)
    since a given time, see `parse_existing_slurm_jobs`.

    The start time is relative to now (`now-<seconds>`), since `sacct` reads
    absolute times in the time zone of the host where it runs.

    Args:
        user: SLURM user.
        since: Unix timestamp.
        now: Unix timestamp of now (only for tests).
    """
    if now is None:
        now = int(time.time())
    seconds = max(now - since, 0)
    return (
        "sacct --noheader --parsable2 --allocations "
        f"--user {user} --starttime now-{seconds}seconds "
        "--format=JobID,State,StdOut"
    )


def parse_existing_slurm_jobs(
    *, sacct_stdout: str, squeue_stdout: str, job_root: str
) -> list[ExistingSlurmJob]:
    """
    SLURM jobs of a Fractal job, from the outputs of `sacct_list_command`
    (also jobs that left the queue) and `squeue_list_command` (current
    state, which wins).

    Args:
        sacct_stdout: Output of `sacct_list_command`.
        squeue_stdout: Output of `squeue_list_command`.
        job_root: Remote folder of the Fractal job.
    """
    found = {}

    def _add(slurm_job_id: str, state: str, stdout: str) -> None:
        parsed = parse_stdout_path(stdout.strip(), job_root)
        # Skip job steps, array and heterogeneous jobs (e.g. `123_4`)
        if parsed is None or not slurm_job_id.isdigit() or not state:
            return
        found[slurm_job_id] = ExistingSlurmJob(
            slurm_job_id=slurm_job_id,
            # E.g. `CANCELLED by 1234`
            state=state.split()[0],
            subfolder=parsed[0],
            prefix=parsed[1],
        )

    for line in sacct_stdout.splitlines():
        fields = line.split("|", 2)
        if len(fields) == 3:
            _add(*fields)
    for line in squeue_stdout.splitlines():
        fields = line.split(maxsplit=2)
        if len(fields) == 3:
            _add(*fields)
    return list(found.values())
