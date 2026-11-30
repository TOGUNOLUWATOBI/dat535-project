# GitHub automation

The [workflows](workflows/README.md) validate changes and run the pipeline on the
school VM. The [scripts](scripts/README.md) plan processing, publish successful
history and smoke-test the GUI.

- Development: `dev` and `ft/further-refactoring-and-cleanup`.
- Production: `main` only, including manual production runs.
- Push validation runs on GitHub-hosted runners. Data processing uses the
  self-hosted runner labelled `linux, dat535`.

Credentials stay on the VM; repository variables identify their locations.
See the [project README](../README.md) for setup and data paths.
