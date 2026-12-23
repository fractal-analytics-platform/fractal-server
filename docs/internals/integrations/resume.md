# Resume of interrupted jobs

If `fractal-server` stops without a graceful shutdown (eg. container restart), its jobs stay `submitted` forever. Resume closes them (`done`/`failed`) or continues them from the interrupted task, taking over (_adopting_) the SLURM jobs that already exist.

Only resource types for which `is_resumable_resource_type` is true can resume, today `slurm_rest` ([SLURM REST runner](./slurm_rest.md)). Jobs of other resources are never touched.

## How it works

All in `fractal_server.runner.v2.resume`, unless stated otherwise.

1. **Plan** (`plan_resume`): read-only, from the database. A job is interrupted if it is `submitted` and started before the current server start (`started_before`).
2. **Apply** (`apply_resume_plan`), in one transaction:
    - lock the job row and write `RESUME boot=<started_before>` in `job.log`, which blocks a second resume after the same server start (e.g. from another gunicorn worker);
    - to resume: delete the run of the interrupted task, with its units and image-status rows (the rerun creates new ones);
    - to close: set the status, and `job.log` to the workflow log plus the reason; then zip the job folder, as at a normal job end.
3. **Run** (`submit_workflow(..., resume=ResumeSpec)`): reuse the local job folder, start from the interrupted task with the type filters replayed up to it and the arguments it had started with, and pass `adopt_since` to the runner.
4. **Adopt** (`BaseSlurmRunner` with `adopt_since`): list the SLURM jobs of the Fractal job once (`_list_existing_slurm_jobs`, matched by stdout path). For each batch:
    - SLURM job with the same submission script as the local `*-slurm-submit.sh` of the interrupted run: adopted (polled, or its outputs fetched if finished);
    - SLURM job with a different or missing script: the job fails (`cannot be adopted`);
    - no SLURM job: submitted.

    Adopted SLURM jobs already in `AccountingRecordSlurm` are not recorded again.

### Triggers

With `FRACTAL_RESUME_JOBS_ON_STARTUP=true`, at server start (`fractal_server.app.resume`):

- each worker lists, in a background thread, the `submitted` jobs started before the server start, and plans and applies each of them; then the row lock and the marker give each job to only one worker;
- the launch arguments of `submit_workflow` (user, profile, resource, cache folder, SSH connection) are built before apply, as in the submit endpoint: if this fails, the job is left untouched and the error is logged;
- each resumed job runs in a new thread, and is added to `app.state.jobs`;
- the graceful shutdown is skipped (whatever `FRACTAL_STOP_SLURM_JOBS_ON_SHUTDOWN`): jobs are left running at shutdown, and resumed at the next start.

Admin endpoints (`/admin/v2/resume/`, also with the setting off):

- `GET /admin/v2/resume/`: the plan of each `submitted` job, without changes;
- `POST /admin/v2/resume/job/{job_id}/`: resume or close one job, as at server start (422 if there is nothing to do, with the reason). With `force=true`, also a job started after the server start (e.g. left by the crash of a single worker): check first that no worker runs it, or it runs twice.

## Cases

`k` is the first task of the job range without a `done` task run.

| Case | Database state | Action |
|---|---|---|
| C1 | No task runs | resume from the first task |
| C2 | All task runs `done` | mark `done` |
| C3 | A task run `failed` | mark `failed` |
| C4 | Task k not started | resume from k |
| C5 | Task k run without units | delete the run, resume from k |
| C6 | Task k run with units | delete the run, resume from k, adopt its SLURM jobs |

NOTE: C4-C6 are marked `failed` instead of resumed if:

- the job was submitted with a `fractal-server` version outside `RESUME_MIN_VERSION` to the current one (see [Server upgrades](#server-upgrades));
- the job runs only on images with a given status (see [Limitations](#limitations)).

### Server upgrades

A job that had started a task is resumed only if it was submitted with a `fractal-server` version from `RESUME_MIN_VERSION` to the current one; otherwise it is marked as failed. A job that had not started any task (C1) runs from the start, as a new job, with any version. `RESUME_MIN_VERSION` must be raised in every release that changes how the SLURM jobs of a task are built or read (e.g. batching, submission scripts, input or output files of the worker), so that jobs of older versions are not resumed.

A job of another version in that range is resumed with a warning in the plan, and two checks remain:

- as for any job, the runner first checks that the worker Python on the cluster (`jobs_slurm_python_worker` of the resource) has the same version as the server;
- the SLURM jobs of task k are adopted only if their submission script equals the one written now. The script does not contain the version, but it changes if the new version writes scripts differently or if the path of the worker Python changed (e.g. one virtual environment per version): then the job fails. Otherwise, the adopted SLURM jobs ran the old version on the cluster, and the new version reads their outputs.

TO DISCUSS IN REVIEW: is a manually raised `RESUME_MIN_VERSION` fine? Any suggestion?

## Notes

- **Why the database is enough**: the end of a task (images, run status, accounting) is saved in one commit, so a task run that is not `done` has no saved results. Unit statuses are saved earlier, while SLURM jobs finish, but they are deleted with the run. SLURM jobs of task k+1 are submitted only after that commit, so none exist for later tasks.
- **SLURM jobs are listed for every resumed job**, also in C1, C4 and C5, where none should exist: if the server stops again right after apply, a C6 job comes back as C4 (its run was deleted) while its SLURM jobs still exist.
- **Crash of a resumed job**: it is resumed again at the next start as after the first crash, nothing counts previous resumes. The `RESUME boot=` marker only blocks a second resume after the same server start (e.g. from another gunicorn worker).
- **Other resource types**: to make one resumable, its `process_workflow` accepts `adopt_since`, its runner implements `_list_existing_slurm_jobs` (for `slurm_ssh`, `_send_many_job_inputs` must stop uploading the inputs of adopted batches), and `is_resumable_resource_type` returns true for it.

### Limitations

- **Shared server start**: the server start must be the same in all workers: the gunicorn master sets it when it loads `fractal_server.gunicorn_fractal` (needs `--logger-class fractal_server.gunicorn_fractal.FractalGunicornLogger`). If a worker does not inherit it (eg with plain uvicorn), it logs an error and does not resume jobs at startup.
- **Crash of a single worker** (not of the whole server): not handled automatically. Its jobs are resumed at the next server start, or by an admin with `POST /admin/v2/resume/job/{job_id}/?force=true`.
- **Jobs that run only on images with a given status**, e.g. "run the workflow again on the images that failed": Fractal picks these images once, when the job starts, by their status in the first task of the job, and keeps that choice for all its tasks. As soon as the job starts a task, those statuses change, so after a restart the same images cannot be picked again and the job would run on other images. Such a job is resumed only if it had not started any task; otherwise it is marked as failed.
- **Task settings edited during the run**, e.g. the user changes the arguments (or `meta`, or type filters) of a task in the web client while the job runs. A normal run ignores such edits: it reads the settings of all tasks once, when the job starts, and keeps them in memory only. A resumed job has lost that copy, so:
    - the interrupted task runs with the settings it had started with (saved in its run), so that its SLURM jobs can be adopted;
    - **the tasks that had not started run with the edited settings**, as their old ones were never saved;
    - if the server stops again between apply and the start of the resumed task, its run (with the saved settings) is already deleted: it also runs with the edited settings, while its adopted SLURM jobs ran with the old ones.

    TO DISCUSS IN REVIEW: potential solutions require changing existing behaviour. Eg. block edits of workflow tasks while a job is `submitted` (as for inserting, reordering or deleting tasks), or save the settings of all tasks when the job starts.
