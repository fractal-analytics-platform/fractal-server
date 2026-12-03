import shlex
import subprocess

import pytest
from devtools import debug

COMMANDS = [
    "fractalctl start --reload --host 0.0.0.0 --port 8000",
    (
        "gunicorn fractal_server.main:app "
        "--workers 1 "
        "--bind 0.0.0.0:8000 "
        "--worker-class fractal_server.gunicorn_fractal.FractalWorker "
        "--logger-class fractal_server.gunicorn_fractal.FractalGunicornLogger "
    ),
]


@pytest.mark.parametrize("cmd", COMMANDS)
def test_startup_commands(cmd, db_create_tables):
    """
    From `man timeout`, exit code 124 is for when COMMAND times out,
    and --preserve-status is not specified.
    """
    debug(cmd)
    out = subprocess.run(shlex.split(f"timeout 2 uv run --frozen {cmd}"))
    debug(out)
    assert out.returncode == 124
