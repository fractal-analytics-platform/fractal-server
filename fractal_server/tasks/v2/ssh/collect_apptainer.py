import time
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import MISSING
from sqlalchemy.exc import NoResultFound

from fractal_server.app.db import get_sync_db
from fractal_server.app.models import Profile
from fractal_server.app.models import Resource
from fractal_server.app.schemas.v2 import FractalUploadedFile
from fractal_server.app.schemas.v2 import TaskCreate
from fractal_server.app.schemas.v2 import TaskGroupActivityAction
from fractal_server.app.schemas.v2 import TaskGroupActivityStatus
from fractal_server.app.schemas.v2.manifest import ManifestV2
from fractal_server.logger import reset_logger_handlers
from fractal_server.logger import set_logger
from fractal_server.ssh._fabric import SingleUseFractalSSH
from fractal_server.ssh._fabric import SSHConfig
from fractal_server.string_tools import interpret_as_bool
from fractal_server.tasks.config import TasksApptainerSettings
from fractal_server.tasks.utils import MANIFEST_FILENAME
from fractal_server.tasks.utils import TASK_GROUP_ID_FILENAME
from fractal_server.tasks.v2.ssh._utils import _customize_and_send_template
from fractal_server.tasks.v2.utils_background import add_commit_refresh
from fractal_server.tasks.v2.utils_background import fail_and_cleanup
from fractal_server.tasks.v2.utils_background import get_activity_and_task_group
from fractal_server.tasks.v2.utils_background import get_current_log
from fractal_server.tasks.v2.utils_background import prepare_tasks_metadata
from fractal_server.tasks.v2.utils_database import (
    create_db_tasks_and_update_task_group_sync,
)
from fractal_server.tasks.v2.utils_pixi import SOURCE_DIR_NAME
from fractal_server.tasks.v2.utils_pixi import parse_stdout_value
from fractal_server.tasks.v2.utils_templates import SCRIPTS_SUBFOLDER
from fractal_server.tasks.v2.utils_templates import customize_template
from fractal_server.utils import get_timestamp

from ._pixi_slurm_ssh import run_script_on_remote_slurm
from ._utils import check_ssh_or_fail_and_cleanup

DEF_TEMPLATE_FILENAME = "apptainer_template.def"
DEF_FILENAME = "apptainer.def"
SIF_FILENAME = "image.sif"
PIXI_LOCK_FILENAME = "pixi.lock"


def _add_nv_flag_for_gpu_tasks(task_list: list[TaskCreate]) -> None:
    """
    Add `--nv` to `apptainer exec`, in-place, for tasks that need a GPU.
    """
    for task in task_list:
        for kind in ("non_parallel", "parallel"):
            command = getattr(task, f"command_{kind}")
            if command is MISSING:
                continue
            meta = getattr(task, f"meta_{kind}") or {}
            if interpret_as_bool(meta.get("needs_gpu", False)):
                setattr(
                    task,
                    f"command_{kind}",
                    command.replace(" exec ", " exec --nv ", 1),
                )


def collect_ssh_apptainer(
    *,
    task_group_id: int,
    task_group_activity_id: int,
    tar_gz_file: FractalUploadedFile,
    resource: Resource,
    profile: Profile,
) -> None:
    LOGGER_NAME = f"{__name__}.ID{task_group_activity_id}"

    # Work within a temporary folder, where also logs will be placed
    with TemporaryDirectory() as tmpdir:
        log_file_path = Path(tmpdir) / "log"
        logger = set_logger(
            logger_name=LOGGER_NAME,
            log_file_path=log_file_path,
        )
        logger.info("START")
        with next(get_sync_db()) as db:
            try:
                task_group, activity = get_activity_and_task_group(
                    task_group_activity_id=task_group_activity_id,
                    task_group_id=task_group_id,
                    db=db,
                    logger_name=LOGGER_NAME,
                )
            except NoResultFound:
                return

            with SingleUseFractalSSH(
                ssh_config=SSHConfig(
                    host=resource.host,
                    user=profile.username,
                    key_path=profile.ssh_key_path,
                ),
                logger_name=LOGGER_NAME,
            ) as fractal_ssh:
                try:
                    # Check SSH connection
                    ssh_ok = check_ssh_or_fail_and_cleanup(
                        fractal_ssh=fractal_ssh,
                        task_group=task_group,
                        task_group_activity=activity,
                        logger_name=LOGGER_NAME,
                        log_file_path=log_file_path,
                        db=db,
                    )
                    if not ssh_ok:
                        return

                    # Check that the (remote) task_group path does not exist
                    if fractal_ssh.remote_exists(task_group.path):
                        error_msg = f"{task_group.path} already exists."
                        logger.error(error_msg)
                        fail_and_cleanup(
                            task_group=task_group,
                            task_group_activity=activity,
                            logger_name=LOGGER_NAME,
                            log_file_path=log_file_path,
                            exception=FileExistsError(error_msg),
                            db=db,
                        )
                        return

                    # Create remote `task_group.path` and `script_dir_remote`
                    # folders
                    script_dir_remote = Path(
                        task_group.path, SCRIPTS_SUBFOLDER
                    ).as_posix()
                    fractal_ssh.mkdir(folder=script_dir_remote, parents=True)
                    fractal_ssh.write_remote_file(
                        path=f"{task_group.path}/{TASK_GROUP_ID_FILENAME}",
                        content=str(task_group_id),
                    )
                    # Write tar.gz file locally and send it to remote path,
                    # and set task_group.archive_path
                    tar_gz_filename = tar_gz_file.filename
                    archive_path_remote = (
                        Path(task_group.path) / tar_gz_filename
                    ).as_posix()
                    archive_path_local = Path(
                        tmpdir, tar_gz_filename
                    ).as_posix()
                    logger.info(f"Write tar.gz file into {archive_path_local}")
                    with open(archive_path_local, "wb") as f:
                        f.write(tar_gz_file.contents)
                    fractal_ssh.send_file(
                        local=archive_path_local,
                        remote=archive_path_remote,
                    )
                    task_group.archive_path = archive_path_remote
                    task_group = add_commit_refresh(obj=task_group, db=db)

                    apptainer_config = TasksApptainerSettings(
                        **resource.tasks_apptainer_config
                    )
                    def_path_remote = Path(
                        task_group.path, DEF_FILENAME
                    ).as_posix()
                    sif_path_remote = Path(
                        task_group.path, SIF_FILENAME
                    ).as_posix()
                    # Command that runs Python inside the container
                    python_command = (
                        f"{apptainer_config.apptainer_bin} exec "
                        f"{sif_path_remote} "
                        "pixi run --as-is "
                        f"--manifest-path /{SOURCE_DIR_NAME}/pyproject.toml "
                        "python"
                    )
                    manifest_path_remote = Path(
                        task_group.path, MANIFEST_FILENAME
                    ).as_posix()
                    pixi_lock_path_remote = Path(
                        task_group.path, PIXI_LOCK_FILENAME
                    ).as_posix()
                    replacements = {
                        (
                            "__APPTAINER_BIN__",
                            apptainer_config.apptainer_bin,
                        ),
                        ("__PIXI_VERSION__", task_group.pixi_version),
                        ("__TAR_GZ_PATH__", task_group.archive_path),
                        ("__TAR_GZ_FILENAME__", tar_gz_filename),
                        (
                            "__TAR_GZ_BASENAME__",
                            tar_gz_filename.removesuffix(".tar.gz"),
                        ),
                        ("__SOURCE_DIR_NAME__", SOURCE_DIR_NAME),
                        ("__SIF_PATH__", sif_path_remote),
                        (
                            "__IMPORT_PACKAGE_NAME__",
                            task_group.pkg_name.replace("-", "_"),
                        ),
                        ("__PYTHON_COMMAND__", python_command),
                        ("__MANIFEST_FILENAME__", MANIFEST_FILENAME),
                        ("__MANIFEST_PATH__", manifest_path_remote),
                        ("__PIXI_LOCK_PATH__", pixi_lock_path_remote),
                    }

                    logger.info("installing - START")

                    # Set status to ONGOING and refresh logs
                    activity.status = TaskGroupActivityStatus.ONGOING
                    activity.log = get_current_log(log_file_path)
                    activity = add_commit_refresh(obj=activity, db=db)

                    prefix = (
                        f"{int(time.time())}_{TaskGroupActivityAction.COLLECT}"
                    )

                    # Customize the definition file and send it to remote
                    def_path_local = Path(tmpdir, DEF_FILENAME).as_posix()
                    customize_template(
                        template_name=DEF_TEMPLATE_FILENAME,
                        replacements=replacements,
                        script_path=def_path_local,
                    )
                    fractal_ssh.send_file(
                        local=def_path_local,
                        remote=def_path_remote,
                    )
                    logger.info(f"Definition file written to {def_path_remote}")
                    activity.log = get_current_log(log_file_path)
                    activity = add_commit_refresh(obj=activity, db=db)

                    # Prepare post-build script
                    post_build_script_path_remote = (
                        _customize_and_send_template(
                            template_filename="apptainer_post_build.sh",
                            replacements=replacements,
                            fractal_ssh=fractal_ssh,
                            script_dir_local=(
                                Path(tmpdir, SCRIPTS_SUBFOLDER)
                            ).as_posix(),
                            script_dir_remote=script_dir_remote,
                            prefix=prefix,
                            logger_name=LOGGER_NAME,
                        )
                    )
                    logger.debug(
                        "Post-build script written to "
                        f"{post_build_script_path_remote=}."
                    )
                    activity.log = get_current_log(log_file_path)
                    activity = add_commit_refresh(obj=activity, db=db)

                    # Build the image and run the post-build script
                    build_command = (
                        f"{apptainer_config.build_env_prefix}"
                        f"{apptainer_config.apptainer_bin} build "
                        f"{sif_path_remote} {def_path_remote}"
                    )
                    logger.info(f"Build command: {build_command}")
                    stdout = run_script_on_remote_slurm(
                        job_name=LOGGER_NAME,
                        commands=[
                            "date",
                            build_command,
                            "date",
                            f"bash {post_build_script_path_remote}",
                        ],
                        workdir_remote=script_dir_remote,
                        slurm_config=apptainer_config.SLURM_CONFIG.model_dump(),
                        fractal_ssh=fractal_ssh,
                        logger_name=LOGGER_NAME,
                        prefix=prefix,
                        db=db,
                        activity=activity,
                        log_file_path=log_file_path,
                        poll_interval=resource.jobs_poll_interval,
                        pre_submission_cmd=(
                            apptainer_config.pre_submission_cmd
                        ),
                    )
                    activity.log = get_current_log(log_file_path)
                    activity = add_commit_refresh(obj=activity, db=db)

                    # Parse stdout. NOTE: `package_root` is a path inside the
                    # container.
                    package_root = parse_stdout_value(stdout, "Package folder")

                    # Read and validate manifest file (copied out of the image)
                    pkg_manifest_dict = fractal_ssh.read_remote_json_file(
                        manifest_path_remote
                    )
                    logger.info(f"Loaded {manifest_path_remote=}")
                    pkg_manifest = ManifestV2(**pkg_manifest_dict)
                    logger.info("Manifest is a valid ManifestV2")

                    logger.info("_prepare_tasks_metadata - start")
                    task_list = prepare_tasks_metadata(
                        package_manifest=pkg_manifest,
                        package_version=task_group.version,
                        package_root=Path(package_root),
                        python_command=python_command,
                    )
                    _add_nv_flag_for_gpu_tasks(task_list)
                    logger.info("_prepare_tasks_metadata - end")

                    logger.info("create_db_tasks_and_update_task_group - start")
                    create_db_tasks_and_update_task_group_sync(
                        task_list=task_list,
                        task_group_id=task_group.id,
                        db=db,
                    )
                    logger.info("create_db_tasks_and_update_task_group - end")

                    # Update task_group data
                    logger.info("Add env_info to TaskGroupV2 - start")
                    task_group.env_info = fractal_ssh.read_remote_text_file(
                        pixi_lock_path_remote
                    )
                    task_group = add_commit_refresh(obj=task_group, db=db)
                    logger.info("Add env_info to TaskGroupV2 - end")

                    # Finalize (write metadata to DB)
                    logger.info("finalising - START")
                    activity.status = TaskGroupActivityStatus.OK
                    activity.timestamp_ended = get_timestamp()
                    activity = add_commit_refresh(obj=activity, db=db)
                    logger.info("finalising - END")
                    logger.info("END")
                    reset_logger_handlers(logger)

                except Exception as collection_e:
                    # Delete corrupted package dir
                    try:
                        logger.info(
                            f"Now delete remote folder {task_group.path}"
                        )
                        fractal_ssh.remove_folder(folder=task_group.path)
                        logger.info(f"Deleted remoted folder {task_group.path}")
                    except Exception as e_rm:
                        logger.error(
                            "Removing folder failed. "
                            f"Original error: {str(e_rm)}"
                        )
                    fail_and_cleanup(
                        task_group=task_group,
                        task_group_activity=activity,
                        log_file_path=log_file_path,
                        logger_name=LOGGER_NAME,
                        exception=collection_e,
                        db=db,
                    )
