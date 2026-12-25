---
title: Coming from Warp
description: Run your Warp YAML files, read Warp results, and know what differs.
---

## Run a Warp file

```sh
s3anvil run-warp get.yml --var Host=127.0.0.1:9000 --preview
s3anvil run-warp get.yml --var Host=127.0.0.1:9000
```

```yaml
warp:
  api: v1
  benchmark: get
  remote:
    host: ['{{ .Host }}']
    tls: false
    bucket: bench
  params:
    duration: 60s
    concurrent: 16
    objects: 10000
    obj:
      size: 64KiB
```

Take the access keys out of the file. s3anvil reads AWS credentials from the environment and rejects
files that contain them. The bucket must exist. Objects go into a fresh prefix, and cleanup removes
only that prefix.

All nine `yml-samples` from the Warp repository work once you remove their credentials. Options
s3anvil doesn't support cause an error, unless they have Warp's default value.

| Benchmark | Notes |
|---|---|
| `get`, `stat` | Random keys. `list-existing: true` reads your own objects. `obj.versions` above 1 needs a versioned bucket. |
| `put` | Leave out `objects`. `post: true` uses signed forms. |
| `delete` | One pass, 100 keys per request by default. |
| `list` | Each operation scans the whole prefix. |
| `mixed` | Add `--live-keys N` on the command line to cap the number of objects. |
| `versioned` | Needs a versioned bucket. |
| `multipart` | Set `obj.parts` and `obj.part-size`. |
| `zip` | Needs a server with ZIP extraction. |

## What behaves differently

| | Warp | s3anvil |
|---|---|---|
| Bucket contents | Wiped before and after a run, unless you pass `--noclear` or `--list-existing` | Never touched outside the run's prefix |
| GET check | Length | Every byte. `--size-only` checks the length |
| `mixed` default | 45% GET, 30% STAT, 15% PUT, 10% DELETE | 90% GET, 10% PUT. Set `--mix` to match |
| Order of operations | Shuffled, and random key choice | Seeded and repeatable |
| Latency at a fixed rate | Starts after the rate limiter | Starts when the request was due, so queueing counts |
| CPU use | All cores | One core per process, more for large PUTs or with agents |

The last two matter most when you compare numbers from both tools.
[How we compared them](../../project/benchmarks/).

## Read Warp results

```sh
s3anvil import-warp warp-get.csv.zst
s3anvil merge-warp --output merged.csv.zst first.csv.zst second.csv.zst
```

Both accept raw traces and v2 aggregate JSON. Raw traces give exact percentiles and error counts.
Merging aggregates needs different client IDs and matching time grids.

## Other settings the importer reads

- **Sizes.** `rand-size: true`, pairs such as `128B,1KiB` and histograms such as `256:1,1024:3`
- **Ranges.** `range: true` or `range-size: 32B`
- **Load.** `rps-limit`, `autoterm` and `host-select`
- **Data protection.** `sse-s3-encrypt`, `sse-c-encrypt`, `md5`, `checksum` and `storage-class`
- **Layout.** `prefix`, `no-prefix`, `keep-data` and `no-clear`

Files can be up to 1 MiB and use simple `{{.Name}}` variables.
