from pathlib import Path

import pytest
from devtools import debug

from fractal_server.app.models import Resource
from fractal_server.app.models import TaskGroupV2
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.ssh._fabric import FractalSSHList
from fractal_server.tasks.config import TasksApptainerSettings
from fractal_server.tasks.config._slurm import TasksSLURMConfig
from fractal_server.tasks.utils import TASK_GROUP_ID_FILENAME
from fractal_server.tasks.v2.ssh.collect_apptainer import DEF_FILENAME
from fractal_server.tasks.v2.ssh.collect_apptainer import SIF_FILENAME
from fractal_server.tasks.v2.utils_pixi import SOURCE_DIR_NAME


@pytest.mark.container
@pytest.mark.ssh
@pytest.mark.fails_on_macos
async def test_task_collection_apptainer_ssh(
    db,
    app,
    client,
    MockCurrentUser,
    override_settings_factory,
    fractal_ssh_list: FractalSSHList,
    pixi_pkg_targz: Path,
    slurm_ssh_resource_profile_db,
):
    resource, profile = slurm_ssh_resource_profile_db
    credentials = dict(
        host=resource.host,
        user=profile.username,
        key_path=profile.ssh_key_path,
    )

    # The pre-submission command creates a marker file
    pre_submission_marker = Path(
        profile.tasks_remote_dir, "pre-submission.txt"
    ).as_posix()
    resource.tasks_apptainer_config = TasksApptainerSettings(
        pixi_version="0.84.1",
        build_env_vars=[
            ("APPTAINER_BINDPATH", ""),
            ("FRACTAL_TEST_VAR", "$HOME"),
        ],
        pre_submission_cmd=f"touch {pre_submission_marker}",
        SLURM_CONFIG=TasksSLURMConfig(
            partition="main",
            cpus=1,
            mem="1G",
            time="60",
        ),
    ).model_dump()
    db.add(resource)
    await db.commit()
    await db.refresh(resource)

    # Assign FractalSSH object to app state
    app.state.fractal_ssh_list = fractal_ssh_list
    fractal_ssh = fractal_ssh_list.get(**credentials)

    override_settings_factory(FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SSH)

    with pixi_pkg_targz.open("rb") as f:
        files = {
            "file": (
                pixi_pkg_targz.name,
                f.read(),
                "application/gzip",
            )
        }

    async with MockCurrentUser(is_verified=True, profile_id=profile.id) as user:
        # 1 / Failed collection - remote folder already exists
        task_group_path = (
            Path(profile.tasks_remote_dir)
            / str(user.id)
            / "mock-pixi-tasks"
            / "1.2.3"
        ).as_posix()
        fractal_ssh.mkdir(folder=task_group_path, parents=True)
        res = await client.post(
            "api/v2/task/collect/apptainer/",
            data={},
            files=files,
        )
        assert res.status_code == 202
        assert res.json()["status"] == "pending"
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        assert res.status_code == 200
        activity = res.json()
        assert activity["status"] == "failed"
        assert "already exists" in activity["log"]
        fractal_ssh.remove_folder(folder=task_group_path)

        # 2 / Failed collection - error during installation, and also
        # during removal of the remote folder. A regular file in place of the
        # parent folder makes both `mkdir -p` and `rm -r` fail.
        parent_path = Path(task_group_path).parent.as_posix()
        fractal_ssh.remove_folder(folder=parent_path)
        fractal_ssh.write_remote_file(path=parent_path, content="")
        res = await client.post(
            "api/v2/task/collect/apptainer/",
            data={},
            files=files,
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        assert activity["status"] == "failed"
        assert "Removing folder failed" in activity["log"]
        fractal_ssh.run_command(cmd=f"rm {parent_path}")

        # 3 / Successful collection
        assert not fractal_ssh.remote_exists(pre_submission_marker)
        res = await client.post(
            "api/v2/task/collect/apptainer/",
            data={},
            files=files,
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        assert res.status_code == 200
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "OK"
        assert activity["timestamp_ended"] is not None
        task_group_id = activity["taskgroupv2_id"]

        db.expunge_all()
        task_group = await db.get(TaskGroupV2, task_group_id)
        assert task_group.env_info is not None
        assert len(task_group.task_list) == 1
        assert Path(task_group.path, SIF_FILENAME).exists()
        txt_file = Path(task_group.path, TASK_GROUP_ID_FILENAME)
        assert txt_file.read_text() == str(task_group.id)

        # `pre_submission_cmd` ran before submitting the build job
        assert fractal_ssh.remote_exists(pre_submission_marker)

        # `build_env_vars` are prefixed to the `apptainer build` command
        assert (
            'Build command: APPTAINER_BINDPATH="" FRACTAL_TEST_VAR="$HOME" '
            "apptainer build "
        ) in activity["log"]

        # Task command runs Python inside the container
        task = task_group.task_list[0]
        debug(task.command_non_parallel, task.command_parallel)
        command = task.command_non_parallel or task.command_parallel
        sif_path = Path(task_group.path, SIF_FILENAME).as_posix()
        assert command.startswith("apptainer exec --nv ")
        assert f" {sif_path} pixi run --as-is " in command
        assert f" /{SOURCE_DIR_NAME}/" in command

        # `PYTHONNOUSERSITE` is set by the image itself (`%environment`)
        stdout = fractal_ssh.run_command(
            cmd=f"/usr/bin/apptainer exec {sif_path} printenv PYTHONNOUSERSITE"
        )
        assert stdout.strip() == "1"

        # 4 / Failed collection - due to non-duplication constraint
        res = await client.post(
            "api/v2/task/collect/apptainer/",
            data={},
            files=files,
        )
        assert res.status_code == 422
        assert "already owns a task group" in str(res.json()["detail"])

        # 5 / Failed collection - corrupted archive makes the image build
        # fail, after the remote folder was created
        files_corrupted = {
            "file": (
                "mock_pixi_tasks-9.9.9.tar.gz",
                b"not a tar.gz archive",
                "application/gzip",
            )
        }
        res = await client.post(
            "api/v2/task/collect/apptainer/",
            data={},
            files=files_corrupted,
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "failed"
        assert "Deleted remoted folder" in activity["log"]
        assert not fractal_ssh.remote_exists(
            Path(task_group_path).parent.joinpath("9.9.9").as_posix()
        )

        # 6 / Deactivate: SIF file is removed, definition file is kept
        sif_path_remote = Path(task_group.path, SIF_FILENAME).as_posix()
        def_path_remote = Path(task_group.path, DEF_FILENAME).as_posix()
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/deactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "OK"
        assert not fractal_ssh.remote_exists(sif_path_remote)
        assert fractal_ssh.remote_exists(def_path_remote)
        res = await client.get(f"api/v2/task-group/{task_group_id}/")
        assert res.json()["active"] is False

        # 7 / Reactivate: SIF file is re-built
        fractal_ssh.run_command(cmd=f"rm {pre_submission_marker}")
        assert not fractal_ssh.remote_exists(pre_submission_marker)
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/reactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "OK"
        assert fractal_ssh.remote_exists(sif_path_remote)
        assert fractal_ssh.remote_exists(pre_submission_marker)
        res = await client.get(f"api/v2/task-group/{task_group_id}/")
        assert res.json()["active"] is True

        # 8 / Failed deactivation - SIF file does not exist
        fractal_ssh.remove_folder(folder=sif_path_remote)
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/deactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        assert activity["status"] == "failed"
        assert "does not exist" in activity["log"]

        # 9 / Failed reactivation - SIF file already exists
        db.expunge_all()
        task_group = await db.get(TaskGroupV2, task_group_id)
        task_group.active = False
        db.add(task_group)
        await db.commit()
        fractal_ssh.write_remote_file(path=sif_path_remote, content="")
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/reactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        assert activity["status"] == "failed"
        assert "already exists" in activity["log"]

        # 10 / Failed reactivation - image build fails (via a fake
        # `apptainer` executable, which `pre_submission_cmd` puts first in
        # `PATH`), and the SIF file is removed
        fractal_ssh.run_command(cmd=f"rm {sif_path_remote}")
        apptainer_config = TasksApptainerSettings(
            **resource.tasks_apptainer_config
        )
        fake_bin_dir = Path(profile.tasks_remote_dir, "fake-bin").as_posix()
        fake_apptainer = f"{fake_bin_dir}/apptainer"
        fractal_ssh.mkdir(folder=fake_bin_dir, parents=True)
        fractal_ssh.write_remote_file(
            path=fake_apptainer,
            content="#!/bin/bash\nexit 1\n",
        )
        fractal_ssh.run_command(cmd=f"chmod +x {fake_apptainer}")
        apptainer_config.pre_submission_cmd = (
            f'export PATH="{fake_bin_dir}:$PATH"'
        )
        resource = await db.get(Resource, resource.id)
        resource.tasks_apptainer_config = apptainer_config.model_dump()
        db.add(resource)
        await db.commit()
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/reactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "failed"
        assert f"Deleted {sif_path_remote}" in activity["log"]
        assert not fractal_ssh.remote_exists(sif_path_remote)
        res = await client.get(f"api/v2/task-group/{task_group_id}/")
        assert res.json()["active"] is False

        # 11 / Failed reactivation - image build fails, and also removal of
        # the SIF file fails. A fake `apptainer` that calls `mkdir` makes
        # the build command (`mkdir build <sif> <def>`) create a folder in place
        # of the SIF file, and then fail since the definition file exists.
        fractal_ssh.write_remote_file(
            path=fake_apptainer,
            content='#!/bin/bash\nmkdir "$@"\n',
        )
        fractal_ssh.run_command(cmd=f"chmod +x {fake_apptainer}")
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/reactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "failed"
        assert f"Removing {sif_path_remote} failed" in activity["log"]
        res = await client.get(f"api/v2/task-group/{task_group_id}/")
        assert res.json()["active"] is False

        # 12 / Failed deactivation - removal of the SIF file fails, since it
        # is a folder (as a leftover of step 11)
        db.expunge_all()
        task_group = await db.get(TaskGroupV2, task_group_id)
        task_group.active = True
        db.add(task_group)
        await db.commit()
        res = await client.post(
            f"api/v2/task-group/{task_group_id}/deactivate/"
        )
        assert res.status_code == 202
        activity_id = res.json()["id"]
        res = await client.get(f"/api/v2/task-group/activity/{activity_id}/")
        activity = res.json()
        debug(activity["log"])
        assert activity["status"] == "failed"
        assert "Is a directory" in activity["log"]
        res = await client.get(f"api/v2/task-group/{task_group_id}/")
        assert res.json()["active"] is True
        fractal_ssh.remove_folder(folder=sif_path_remote)
