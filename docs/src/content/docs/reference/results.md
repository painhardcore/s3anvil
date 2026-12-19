---
title: Results and exports
description: Read, compare, merge and export results, and watch a run live.
---

Each phase prints one line of JSON and saves a full result in the run directory.

| Command | Use |
|---|---|
| `s3anvil serve RUN` | Browse results at `127.0.0.1:7762` |
| `s3anvil analyze RESULT.json` | Print a saved summary again |
| `s3anvil compare A.json B.json` | Compare two results, with optional limits |
| `s3anvil merge A.json B.json` | Combine repeats of one workload into one distribution |
| `s3anvil gate RESULT.json` | Pass or fail, for [CI](../../guides/ci/) |

A percentile is `null` when nothing succeeded. Mixed results have p50, p95 and p99 for each operation
under `by_op`.

## Prometheus

```sh
s3anvil --prometheus-listen 127.0.0.1:9108 bench get RUN --duration 600
```

This exposes live success, error and byte counts for a local run. `s3anvil serve` also has `/metrics`,
with totals from saved results. Neither has a login, so keep them on a private address.

## InfluxDB

Set `INFLUX_ENDPOINT`, `INFLUX_ORG`, `INFLUX_BUCKET` and `INFLUX_TOKEN`, then add `--influx` to a phase
to send counters about once a second. For a finished result:

```sh
s3anvil export-influx RESULT.json --endpoint http://influx:8086 --org lab --bucket storage
```

Without those options it prints the line protocol.

## Traces

`--trace` saves every request to a compressed TSV file, one per worker. With `--rate`, each row has the
time the request was due, when it was sent and when it finished. [Filter, plot or
replay](../../guides/replay/) them.

Traces and reports hide credentials but keep object keys. Check them before sharing.
