"""
NOTE: Do not import any 3rd-party dependency from this module, since it is also
part of `runner/executors/slurm_common/remote.py` - which needs to run in an
environment where no dependencies are installed.
"""


class TaskExecutionError(RuntimeError):
    """
    Forwards errors occurred during the execution of a task

    This error wraps and forwards errors occurred during the execution of
    tasks, when the exit code is larger than 0 (i.e. the error took place
    within the task). This error also adds information that is useful to track
    down and debug the failing task within a workflow.

    Attributes:
        workflow_task_id:
            ID of the workflow task that failed.
        workflow_task_order:
            Order of the task within the workflow.
        task_name:
            Human readable name of the failing task.
    """

    workflow_task_id: int | None = None
    workflow_task_order: int | None = None
    task_name: str | None = None

    def __init__(
        self,
        *args,
        workflow_task_id: int | None = None,
        workflow_task_order: int | None = None,
        task_name: str | None = None,
    ) -> None:
        super().__init__(*args)
        self.workflow_task_id = workflow_task_id
        self.workflow_task_order = workflow_task_order
        self.task_name = task_name


class TaskOutputValidationError(ValueError):
    pass


class JobExecutionError(RuntimeError):
    """
    JobExecutionError

    Attributes:
        info:
            A free field for additional information
    """

    info: str | None = None

    def __init__(
        self,
        *args,
        info: str | None = None,
    ) -> None:
        super().__init__(*args)
        self.info = info

    def assemble_error(self) -> str:
        if self.info:
            content = f"\n{self.info}\n\n"
        else:
            content = str(self)
        message = f"JobExecutionError\n{content}"
        return message


class SlurmConfigError(ValueError):
    pass


class JobDetached(BaseException):
    """
    The runner detached from a Fractal job, because of an app shutdown with
    `FRACTAL_SHUTDOWN_MODE=detach`: its SLURM jobs keep running, and the
    Fractal job stays `submitted`.

    This is a `BaseException` (like `SystemExit`), so that the error handling
    of the runner (`except Exception`), which marks history units and jobs as
    failed and cancels SLURM jobs, does not catch it.
    """
