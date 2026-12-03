# Workflow branches and execution

| Workflow | Push branches | Scheduled processing | Manual processing |
| --- | --- | --- | --- |
| `dev.yml` | `dev`, `ft/further-refactoring-and-cleanup`; validation only | Daily 07:15 UTC, checking out `dev` | Either development branch, using its selected commit |
| `prod.yml` | `main`; validation, processing and deployment | Daily 07:15 UTC on `main` | `main` only; deployment requires its checkbox |
| `tests.yml` | `main`, `dev`, `ft/further-refactoring-and-cleanup` for relevant changes | None | Run the Spark/fixture suite |

The test workflow also checks pull requests targeting `main` or `dev`.
Development manual runs from other branches and production manual runs outside
`main` skip their jobs. Production has no feature-branch execution path.

GitHub schedules use the workflow on the repository's default branch. Dev's
scheduled validation resolves `dev` to a commit, then passes that same commit
to its processing job. Manual Dev runs respect the branch selected in Actions.
The corresponding changes must exist on the selected branch before execution.

Dev outputs go to `/srv/dat535/data/dev/runs/`; Prod outputs go to
`/srv/dat535/data/prod/runs/`. GUI ports are 8502 and 8501 respectively. Both
processing jobs share `dat535-processing` concurrency to serialize Spark on the
VM. Pushes to a development branch do not download data or restart either GUI.

Manual inputs select dates and the starting layer. Prod also selects
`gold_mode: incremental` or `rebuild`; see [incremental Gold](../../docs/incremental-gold.md).
Logs and timings are retained as seven-day Actions artifacts.
