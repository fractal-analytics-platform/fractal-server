# Resume of orphaned jobs

If `fractal-server` stops while jobs are running (a hard crash such as `kill -9` or the OOM killer, or a graceful shutdown with `FRACTAL_SHUTDOWN_MODE=detach`), its jobs stay `submitted`. The resume feature detects these _orphaned_ jobs and either closes them (`done`/`failed`) or restarts the workflow from the interrupted task, adopting the SLURM jobs that are still running or already finished.

Resume is only available for runners that support it (`BaseRunner.supports_resume`): the `slurm_sudo` runner (SLURM jobs listed with `sacct` and `squeue`, run as the SLURM user), the `slurm_ssh` runner (the same commands, over SSH) and the [SLURM REST runner](./slurm_rest.md) (`/slurmdb/jobs` and `/jobs`). Jobs of the `local` runner are never touched.

## Endpoints (superuser only)

| Call | What it does | Changes anything? |
|---|---|---|
| `GET /admin/v2/resume/orphans/` | Plan for every `submitted` job started before the server start | No |
| `GET /admin/v2/resume/job/{id}/` | Plan for one job (no start-time cutoff) | No |
| `POST /admin/v2/resume/job/{id}/` | Apply the plan: mark done/failed, or relaunch | Yes |

Query parameters:

- `started_before` (`GET .../orphans/` only): cutoff, default is the server start;
- `check_remote=false` (`GET` only): skip the SLURM checks;
- `force=true` (`POST` only): also accept a job started after the server start.

## Startup resume

With `FRACTAL_RESUME_ON_STARTUP=true` (see [`ResumeSettings`](../../configuration.md#fractal_server.runner.v2.resume.settings.ResumeSettings)), every server start does in the background what the endpoints do: for each `submitted` job started before the server start, build its plan and apply it. Refused plans are only logged (`Startup resume: ...` lines), for an admin to check with the endpoints.

- It runs in a background task, so a slow SLURM call does not delay the startup. Errors are logged per job and never raised; a crash at any point leaves the job `submitted`, and the next start plans it again.
- Every gunicorn worker starts it, but only the first one that creates a lock file (`fractal-resume-<server start>.lock` in the temporary folder) runs it; the others log `run by another worker`.
- Resumed jobs are added to `app.state.jobs`, so the graceful shutdown handles them like any other job.

### Server start time

The default cutoff and the resume marker use the start time of the **gunicorn master**, so that all workers share it. Gunicorn imports `fractal_server.gunicorn_fractal` in the master (through `--logger-class fractal_server.gunicorn_fractal.FractalGunicornLogger`), which sets `FRACTAL_SERVER_BOOT_TIMESTAMP` in the environment; workers, forked later, inherit it. Without gunicorn, it is the start of the single server process.

## Cases

The decision uses the database only; SLURM is queried for safety checks and to list the SLURM jobs to adopt. `k` is the first task of the job range without a `done` task run.

| Case | Database state | Action |
|---|---|---|
| C0 | `working_dir` not set (crash inside the job submission of an older version) | `mark_failed` |
| C1 | No task runs | `resume` from the first task |
| C2 | All tasks `done` | `mark_done` |
| C3 | A task run `failed` | `mark_failed` |
| C4 | Task k not started | `resume` from k |
| C5 | Task k run without units | delete the run, `resume` from k |
| C6 | Task k run with units (finished or not) | delete the run, `resume` from k, adopt SLURM jobs |

The plan is refused (nothing changes) if, among others: the project, workflow or dataset was deleted, the job folder is missing, task k changed since it started, the image selection would differ, SLURM jobs exist for later tasks, or any SLURM call fails.

## Apply and adoption

- Each run of a job (`submit_workflow`) holds a PostgreSQL advisory lock of the job, in a dedicated database session: it is released when the run ends, and also when its process is killed. Applying a plan takes the same lock, and hands it over to the relaunched run; if another session holds it, another worker, process or host runs the job, and the plan is refused. So a job never runs twice at the same time, even with workers that do not share the server start (e.g. `uvicorn --workers`) or with two servers on the same database. A plan is also refused if `job.log` changed since it was made (e.g. another resume).
- `POST` locks the job row (`FOR UPDATE SKIP LOCKED`), writes a marker `RESUME boot=<server start> k=<k> <case> -> <action>` in `job.log` and commits once. The marker blocks a second resume of the job by the same server start (also from another worker) and lets an interrupted resume be recognised. Mark-only cases then zip the job folder, as at a normal job end.
- The relaunched job starts at task k with the replayed type filters, in the existing job folder (a leftover `detach` file is removed). For each SLURM job of task k, the runner adopts the existing SLURM job of the same batch (same stdout path) if it was submitted with the same script: if pending or running it keeps polling, if finished it fetches the outputs. Missing SLURM jobs are submitted (for `slurm_ssh`, only their input files are sent, not to overwrite the remote files of adopted jobs); if the script of an existing one differs or is missing, the task fails.

## Detach on shutdown

With `FRACTAL_SHUTDOWN_MODE=detach`, a graceful shutdown asks the runners of the process to detach: they stop following their SLURM jobs without cancelling them, and the jobs stay `submitted`, ready for the next start to resume them. A `detach` file in the folder of a job does the same for that job only. With the default (`cancel`), SLURM jobs are cancelled and jobs are marked as failed, as without resume.

The request is made as soon as the worker receives SIGTERM or SIGINT: uvicorn waits for its background tasks, that is the running jobs, before it runs the lifespan teardown, so the teardown alone would come too late (gunicorn kills the worker after `--graceful-timeout`). The teardown then waits at most `FRACTAL_GRACEFUL_SHUTDOWN_TIME` for the runners to stop.

## Limitations

- **One server instance at a time.** The job lock prevents two runs of a job, but with two instances (e.g. two Kubernetes pods during a rolling update) the old one may still cancel its jobs at its shutdown (`FRACTAL_SHUTDOWN_MODE=cancel`). On Kubernetes, use the `Recreate` deployment strategy (`replicas: 1` alone is not enough).
- Each running job holds one database connection for its lock (outside of the connection pool).
- If a single gunicorn worker dies while the server keeps running, its jobs started after the server start, so they are not listed as orphans. They can be resumed with `POST ...?force=true`, but only once no live worker runs them.
- The shared start time relies on `--logger-class fractal_server.gunicorn_fractal.FractalGunicornLogger`; without it, each worker uses its own start time.
- There is no limit on the number of resumes of the same job.

## Testing

In `tests/v2/test_08_backends/`, no cluster needed: `test_resume_plan.py`, `test_resume_startup_unit.py`, `test_slurm_adopt.py`, `test_slurm_detach.py`, `test_slurm_sudo_self_mode.py`, `test_slurm_ssh_adopt.py`.
