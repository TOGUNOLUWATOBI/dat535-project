# Silver study evidence

Read [REPORT.md](REPORT.md) for the controlled broadcast-join experiment.

- `single-day-results.json`: three baseline/candidate pairs for 19 November.
- `multi-date-results.json`: one pair for five sampled dates.
- `join-plans.txt`: selected sort-merge joins become broadcast hash joins.
- `broadcast-size-metrics.json`: relation-size evidence and broadcast overhead.

All ten Silver tables match. Median one-day runtime improves 8.4%; the five-date
pair improves 23.1%, reduces shuffle 38.7% and removes observed disk spill.
Sampled process-group memory rises about 7%. These results describe this VM and
the fixed cohorts, not a cluster or full-history estimate.

Complete logs and frozen sources remain under
`/srv/dat535/benchmarks/2026-11-28-silver/` on the VM. Reproduction tools are in
[scripts/performance](../../../scripts/performance/README.md).
