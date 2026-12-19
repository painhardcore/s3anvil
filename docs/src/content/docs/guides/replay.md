---
title: Replay a trace
description: Replay recorded S3 traffic against another server, and shrink a failure to a few requests.
---

Record a workload with `--trace`, then replay the same requests, with the same timing, somewhere else.

```sh
s3anvil bench mixed $RUN --rate 200 --duration 60 --trace
s3anvil replay $RUN/trace-*.tsv.zst --target $OTHER_RUN --preview
s3anvil replay $RUN/trace-*.tsv.zst --target $OTHER_RUN --speed 2
```

`--target` is a run on the other server. s3anvil takes its connection and object size, then works in a
new prefix and cleans up. `--speed 2` halves the time between requests. `--preview` sends nothing.

Raw traces from Warp (`warp --full`) work too.

## What it supports

- GET, HEAD, PUT and DELETE on single keys, plus ranges and batch deletes from native traces
- one bucket, and objects that match the target's size
- up to a million requests and objects. Change that with `--max-requests`, `--max-objects` and
  `--max-bytes`

To replay reads that failed, say which status you expect, such as `--failure-status 404`.

## Shrink a failure

```sh
s3anvil replay trace.tsv.zst --target $RUN --minimize
```

When a request fails, `--minimize` looks for the smallest group of requests that fails the same way.
It saves the failing request, its S3 request ID and the remaining events to `replay/failure.json`. It
starts from the eight events before the failure. `--minimize-window` raises that to at most 256.

## Filter and plot

```sh
s3anvil analyze-trace $RUN/trace-*.tsv.zst --op get --series-ms 1000
s3anvil analyze-trace warp.csv.zst --from-us 5000000 --details
```

The output is CSV, as totals, intervals or single requests. Filter by `--op`, `--endpoint`,
`--client`, size and time.
