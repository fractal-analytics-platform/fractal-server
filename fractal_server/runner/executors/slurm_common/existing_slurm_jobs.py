"""
SLURM jobs that already exist on the cluster, for the resume of a Fractal job.

They are identified by the stdout path that SLURM stores for each job.
"""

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
