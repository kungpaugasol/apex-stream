# Committed benchmark references

`docs/benchmarks/` holds the reference run that `benchcmp` compares against and
the dashboard screenshot used by `docs/load-testing.md`.

## Baseline

`baseline/` is one full run of the deterministic `baseline` scenario:

| Field | Value |
|---|---|
| Scenario | `bench/scenarios/baseline.yaml` |
| Seed | `1` |
| Target | 2000 records/s for 120s (250k produced, 5s warmup excluded) |
| Git SHA | `3b69735` |
| Compose hash | `4bf820e4…a6f440` |
| Scenario hash | `d4b1e22e…fe52f` |
| Artifacts | `manifest.json`, `scenario.json`, `summary.md` |

The base SHA is the commit the run was cut from. It was captured from the
phase-5 working tree that adds the duplicate-ratio sampler, dashboards, alerts,
and docs; the workload path and scenario are unchanged from `3b69735`.
Regenerate and replace these files whenever the stack, scenario, or reference
host changes.

## Compare a run

```bash
# Compare the committed baseline with a new deterministic run.
make bench3 ARGS=baseline
make bench-vs-baseline ARGS=bench/results/<timestamp>-baseline

# Or compare any two manifests / run directories.
make benchcmp ARGS="bench/results/<a> bench/results/<b>"
```

`benchcmp` prints throughput, p50/p95/p99, peak lag, and duplicate rate side by
side. The nightly bench-smoke workflow uploads each run's `manifest.json`,
`metrics.json`, `invariants.json`, and logs as artifacts; download one and point
`benchcmp` at it to explain a regression.

## Rules

- Commit the `manifest.json` that the harness wrote. Do not hand-edit Prometheus
  or reconciliation values.
- Keep the seed, scenario hash, compose hash, and image digests: they are what
  makes the comparison meaningful.
- A new baseline is required after changing host limits, service images, the
  topic partition count, or the ClickHouse schema.
- Do not treat the screenshot as a benchmark. It is a visual smoke check.

![Apex Stream dashboard](dashboard.png)
