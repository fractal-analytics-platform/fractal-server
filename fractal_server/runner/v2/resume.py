"""
Resume of jobs interrupted by a server restart.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class ResumeSpec:
    """
    Where `submit_workflow` continues an interrupted job.

    Attributes:
        first_task_index: First task to run (instead of the job one).
        type_filters: Type filters at that task (instead of the job ones).
        adopt_since: Unix timestamp, lower bound for adoptable SLURM jobs.
    """

    first_task_index: int
    type_filters: dict[str, bool]
    adopt_since: int
