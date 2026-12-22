"""
SLURM jobs that already exist on the cluster, for the resume of a Fractal job.

They are identified by the stdout path that SLURM stores for each job.
"""

from pydantic import BaseModel

# See `SlurmJob.slurm_stdout_remote_path`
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
    stdout: str | None, job_root: str, slurm_job_id: str
) -> tuple[str, str] | None:
    """
    Split `{job_root}/{subfolder}/{prefix}-slurm-%j.out` into
    `(subfolder, prefix)`, or return `None` if `stdout` has another form.

    `%j` may also be expanded to `slurm_job_id` (`GET /jobs` before Slurm
    25.05, i.e. API versions up to v0.0.42).

    Args:
        stdout: Stdout path of a SLURM job, as stored by SLURM.
        job_root: Remote folder of the Fractal job.
        slurm_job_id: ID of the SLURM job.
    """
    head = f"{job_root.rstrip('/')}/"
    if not stdout or not stdout.startswith(head):
        return None
    # Drop the expanded form and `slurm_job_id` when dropping API <= v0.0.42
    for suffix in (STDOUT_SUFFIX, f"-slurm-{slurm_job_id}.out"):
        if stdout.endswith(suffix):
            break
    else:
        return None
    subfolder, _, prefix = stdout[len(head) : -len(suffix)].partition("/")
    if not subfolder or not prefix or "/" in prefix:
        return None
    return subfolder, prefix
