# SLURM test containers

## `slurmrestd_ca.pem`

Public certificate of the test-only CA that signs the TLS certificate of `slurmrestd` in the SLURM container (`https://localhost:6820`). The `slurm_rest` tests use it as `ca_bundle` (see `tests/fixtures_slurm_rest.py`).

It is a copy of `images/ubuntu24-slurm/tls/ca.pem` from [fractal-containers](https://github.com/fractal-analytics-platform/fractal-containers) (added in #184, which also explains how it was generated).
NOTE: If that file changes, copy it here again.
