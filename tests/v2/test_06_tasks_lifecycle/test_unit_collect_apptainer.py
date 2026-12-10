from pydantic import MISSING

from fractal_server.app.schemas.v2 import TaskCreate
from fractal_server.tasks.v2.ssh.collect_apptainer import (
    _add_nv_flag_for_gpu_tasks,
)

CMD = "/usr/bin/apptainer exec /some/image.sif python /src/task.py"
CMD_NV = "/usr/bin/apptainer exec --nv /some/image.sif python /src/task.py"


def test_add_nv_flag_for_gpu_tasks():
    task_list = [
        # Non-parallel task, with or without GPU
        TaskCreate(
            name="np-gpu",
            version="1",
            command_non_parallel=CMD,
            meta_non_parallel={"needs_gpu": True},
        ),
        TaskCreate(
            name="np-gpu-str",
            version="1",
            command_non_parallel=CMD,
            meta_non_parallel={"needs_gpu": "true"},
        ),
        TaskCreate(
            name="np-no-gpu",
            version="1",
            command_non_parallel=CMD,
            meta_non_parallel={"needs_gpu": False},
        ),
        TaskCreate(
            name="np-no-meta",
            version="1",
            command_non_parallel=CMD,
        ),
        # `needs_gpu` for a kind without command is ignored
        TaskCreate(
            name="np-gpu-in-parallel-meta",
            version="1",
            command_non_parallel=CMD,
            meta_parallel={"needs_gpu": True},
        ),
        # Compound task, with GPU only for the parallel part
        TaskCreate(
            name="compound",
            version="1",
            command_non_parallel=CMD,
            command_parallel=CMD,
            meta_parallel={"needs_gpu": True},
        ),
    ]

    _add_nv_flag_for_gpu_tasks(task_list)

    commands = {
        task.name: (task.command_non_parallel, task.command_parallel)
        for task in task_list
    }
    assert commands == {
        "np-gpu": (CMD_NV, MISSING),
        "np-gpu-str": (CMD_NV, MISSING),
        "np-no-gpu": (CMD, MISSING),
        "np-no-meta": (CMD, MISSING),
        "np-gpu-in-parallel-meta": (CMD, MISSING),
        "compound": (CMD, CMD_NV),
    }
