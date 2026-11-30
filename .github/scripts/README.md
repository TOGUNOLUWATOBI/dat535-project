# Pipeline orchestration scripts

Run commands from the repository root with the processing environment active.

| File | Responsibility |
| --- | --- |
| `run_dev_pipeline.py` | Plan and execute Bronze through Gold in a fresh run root; record logs/timings and run GUI checks. Supports both environments. |
| `pipeline_history.py` | Prepare a read-only Silver history view and publish successful inputs/Gold pointers. Reject duplicate authorities and failed candidates. |
| `smoke_dev_gui.py` | Render the five GUI pages with Streamlit AppTest against the selected outputs. |

Preview without downloading, starting Spark or creating outputs:

```bash
python .github/scripts/run_dev_pipeline.py --environment dev \
  --dates yesterday --run-root /srv/dat535/data/dev/runs/preview --dry-run
```

Production supplies `--history-silver-runs /srv/dat535/data/silver/kol/runs` and
defaults to incremental Gold. Development normally builds only its selected
dates. The runner stops after a failed step and retains `metadata/run.json` and
step logs. Publication and GUI deployment are separate workflow steps.

See [workflow routing](../workflows/README.md), [incremental Gold](../../docs/incremental-gold.md)
and [tests](../../tests/README.md).
