---
title: Scenario files
description: Describe a multi-step workload in JSON, preview its cost and run several tenants at once.
---

```json
{
  "version": 1,
  "dataset": {
    "bucket": "bench", "endpoint": "http://127.0.0.1:9000",
    "objects": 2000, "size": {"$var": "SIZE"}, "seed": 1, "concurrency": 16,
    "virtual_host": false, "output": ".s3anvil"
  },
  "warmup": ["get"],
  "phases": [
    "put",
    {"op": "get", "concurrency": 32, "load": {"duration_s": 30, "key_order": "random"}},
    {"op": "get", "load": {"duration_s": 30, "rate": 500}}
  ],
  "cleanup": true
}
```

```sh
s3anvil run scenario.json --var SIZE=65536 --preview
s3anvil run scenario.json --var SIZE=65536
```

Load settings have the same names as the command-line options, with underscores. `--duration` is
`duration_s`. `{"$var": "NAME"}` is replaced by a JSON value from `--var`.

- **Agents.** `"agents": ["local", "bench@host2"]` in a phase.
- **At the same time.** `{"parallel": [{"op": "get"}, {"op": "stat"}]}` runs phases together.
- **Throwaway buckets.** `"managed_buckets": 2` instead of `"bucket"`.

## Preview and limits

`--preview` checks the file and prints the steps, endpoints and the number of requests, objects and
bytes. It sends nothing to S3. Set limits to stop a typo from turning into a bill:

| Limit | Applies to |
|---|---|
| `--max-requests` | Operations. Some use several HTTP requests |
| `--max-objects` | Objects written, including overwrites |
| `--max-bytes` | Bytes transferred, without protocol overhead |
| `--max-duration` | Seconds until the run is cancelled |

If s3anvil can't work out a bound, such as the request count of an unpaced timed phase, setting that
limit rejects the run.

## Cost estimate

```json
{"per_1000_requests": 0.005, "per_gib_transferred": 0.08, "per_gib_month": 0.02, "retention_hours": 24}
```

`s3anvil run scenario.json --var SIZE=65536 --preview --prices prices.json` adds an estimate from your
own rates. It leaves out provider-specific fees, retries and cleanup.

## Several tenants

```json
[
  {"name": "reader", "profile": "read", "run": "source", "op": "get", "requests": 10000, "concurrency": 8, "rate": 200},
  {"name": "writer", "profile": "write", "run": "template", "op": "put", "requests": 2000, "concurrency": 4}
]
```

`s3anvil tenants tenants.json` runs the jobs together, each with its own AWS profile. Use it to see
whether one tenant slows down another. Writers use a new prefix and clean up.
