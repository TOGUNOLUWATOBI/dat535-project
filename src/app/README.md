# Streamlit punctuality explorer

`gold_app.py` reads published Gold Parquet with pandas/PyArrow; it does not start
Spark. The five pages show network trends, lines, stops, timetable changes and
data quality. Silver supplies quay names and planned service changes.

Run from the repository root:

```bash
bash src/app/run_gui.sh --restart
```

The helper uses `~/dat535-gui-env/bin/python`, binds all interfaces and writes
`metadata/gui.log` under the selected data root. Without `--restart`, it runs in
the foreground. Configure:

- `DAT535_DATA_ROOT`: default `/srv/dat535/data`.
- `DAT535_GOLD_RUN`, `DAT535_SILVER_RUNS`: explicit published inputs; the standalone
  default Gold snapshot is `gold-kol-53d-2026-v2`.
- `DAT535_GUI_PORT`: 8501 by default; development deployment uses 8502.
- `DAT535_GUI_PYTHON`: override the GUI interpreter.

Workflows supply their successful run paths and check pages before deployment.
Use VS Code/SSH port forwarding when direct public access is unavailable.
Metric limitations are documented in [Gold](../pipeline/Gold/README.md).
