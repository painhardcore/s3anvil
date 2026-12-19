---
title: Find the limit
description: Find the highest request rate a server sustains within your latency target.
---

"How many requests per second can it handle?" only has an answer once you say how slow is too slow.
`sweep` tries a series of rates and tells you the last one that met your target.

```sh
s3anvil sweep $RUN --op get --concurrency 16,64 --rates 500,1000,2000,4000 \
  --duration 30 --max-p99-us 20000 --max-miss-pct 0.1
```

This runs each worker count at each rate for 30 seconds. A series stops at the first rate where p99
goes over 20 ms, a request fails or more than 0.1% of arrivals are missed. Then it retests the last pass and the first
failure. If either verdict changes, the sweep fails instead of reporting a number you can't repeat.

By default no misses or errors are allowed, which is too strict for most machines. `--max-error-pct` sets
the limit for errors. Leave out `--rates`
to scan worker counts at full speed.

The final JSON goes to `RUN/sweeps/`, with a link to the full result of each trial. If the highest
rate passes, you haven't found the limit yet, so add higher rates.

## Watch it degrade

A ramp shows where latency starts to climb:

```sh
s3anvil bench get $RUN --rate 500 --end-rate 5000 --duration 120 --concurrency 64 --trace
```

Split the trace into one-second steps to plot it:

```sh
s3anvil analyze-trace "$RUN"/trace-*.tsv.zst --series-ms 1000 > ramp.csv
```

## Spread it over several machines

Add `--agent user@host` once per machine. The rate and worker count are totals across all agents.
See [distributed load](../distributed/).
