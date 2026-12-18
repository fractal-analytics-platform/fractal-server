import json
import os
import subprocess
import sys

from fractal_server.gunicorn_fractal import BOOT_TIMESTAMP_ENV_VAR

CODE = """
import json, os
from fractal_server.gunicorn_fractal import BOOT_TIMESTAMP_ENV_VAR
from fractal_server.runner.v2.resume.plan import SERVER_BOOT_TIMESTAMP
from_env = os.environ[BOOT_TIMESTAMP_ENV_VAR]
print(json.dumps([from_env, str(SERVER_BOOT_TIMESTAMP)]))
"""


def test_boot_timestamp_not_inherited(tmp_path):
    """
    A value inherited from an earlier start (e.g. the re-exec of the
    gunicorn master) is replaced by the time of this start.
    """
    old = "2020-01-01T00:00:00+00:00"
    env = dict(os.environ, **{BOOT_TIMESTAMP_ENV_VAR: old})
    out = subprocess.run(
        [sys.executable, "-c", CODE],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        cwd=tmp_path,
    ).stdout
    from_env, boot = json.loads(out.strip().splitlines()[-1])
    assert from_env != old
    assert from_env.startswith(boot[:10])
    assert not boot.startswith("2020")
