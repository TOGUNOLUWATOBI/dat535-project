# Gold study evidence

Start with [REPORT.md](REPORT.md) for settings, measurements and limitations.
The change replaces four event scans/unions with one explode projection and
combines five scalar percentile aggregates into two arrays, retaining accuracy.

- `single-day-results.json`: three pairs for 19 November, source hashes and comparisons.
- `multi-date-results.json`: one pair covering five dates across the year.
- `production-heap-check.json`: separate one-day candidate check with a 1 GB heap.
- `event-projection-plans.txt`: physical scan/projection evidence.

Median one-day runtime improved 30.8%; all nine Gold tables matched. These checks
preserve baseline semantics, including defects still open at measurement time.
Full logs, event logs and memory traces remain under
`/srv/dat535/benchmarks/2026-11-28/` on the VM.
