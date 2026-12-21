# SLURM REST runner

For `slurm_rest` resources, `SlurmRestRunner` (a subclass of `SlurmSSHRunner`) submits, polls and cancels SLURM jobs through [`slurmrestd`](https://slurm.schedmd.com/rest.html) over HTTPS, with the SSO token of the Fractal user, instead of running `sbatch`, `squeue` and `scancel` over SSH. SSH (as `Profile.username`, the SSH user of the profile) is still used for everything else (version checks, `mkdir`, fetching outputs, and task collection via pip, wheel and pixi).

`GET /api/v2/job/squeue/` also goes through `slurmrestd` (`GET /jobs`, with the user's token) and returns a table with the same columns as `squeue`; `scope=user` shows the jobs of the SLURM user (the SSO `sub`, not `Profile.username`).

This runner supports resuming of job interrupted by a server stop, see [Resume of interrupted jobs](./resume.md).

## Configuration

Set `FRACTAL_RUNNER_BACKEND=slurm_rest`. Resources and profiles have the same fields as `slurm_ssh` ones, plus `jobs_runner_config.rest` (see the `rest` field of [`JobRunnerConfigSLURMRest`](./runners.md#fractal_server.runner.config._slurm_rest.JobRunnerConfigSLURMRest)): the `slurmrestd` URL, the API version (`v0.0.40` to `v0.0.45`), and an optional CA bundle.

## Assumptions

- **`slurmrestd` trusts Fractal's identity provider.** The access token that fractal-server stores at each SSO login is sent as SLURM token, so Slurm must accept it (`AuthAltTypes=auth/jwt`, with the identity provider's keys in `jwks` and `userclaimfield=sub`).
- **The SSO `sub` is the user on the cluster.** SLURM jobs run as this user, which must exist on the cluster. Each Fractal user has exactly one SSO account, and its access token is a JWT with this `sub`.
- **fractal-server refreshes the token** with the stored refresh token and its OAuth client (`OAUTH_*` settings). When it cannot (e.g. the refresh token expired), the user must log in to Fractal again.
- **If SSH and SLURM users differ** they must share a UNIX group that owns the jobs folder, and task environments and data are accessible to the SLURM users.
- **Jobs get no login environment**: `PATH` is the one of the SSH user, `HOME` and `USER` those of the SLURM user (i.e. no `module`, no `~/.bashrc`).
- **`#SBATCH` lines are translated** into the JSON job description, since `slurmrestd` ignores them: one option per line, and unsupported options (also in `extra_lines`) are an error.

## Known limitations

- If job states cannot be queried (expired login, `slurmrestd` down), the job stays `submitted` and polling is retried with no time limit; the user is not notified.
