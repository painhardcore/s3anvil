---
title: Use it in CI
description: Fail a build when storage returns wrong data or gets slower.
---

## Fail on errors

```sh
s3anvil bench mixed $RUN --rate 200 --duration 60 --concurrency 16
s3anvil gate $RUN/Mixed-*.json --max-p99-us 50000 --junit storage.xml
```

`gate` exits nonzero if a result has failures, missed arrivals or cancelled work, or if p99 goes over
the budget. It also writes JUnit XML, which most CI systems display.

| Option | Default |
|---|---|
| `--max-failed` | 0 |
| `--max-missed` | 0 |
| `--min-successful` | 1 |
| `--max-retried` | no limit |
| `--max-p99-us` | no limit |

## Fail on regressions

Keep a result from a known good build and compare against it:

```sh
s3anvil compare baseline.json $RUN/Get-*.json \
  --min-throughput-ratio 0.90 --max-p99-ratio 1.20
```

Shared CI runners are noisy. Use wide limits there, and tight ones only on dedicated hardware.

## Check the API, not just the speed

```sh
s3anvil suite $RUN --extended
s3anvil capabilities $RUN --probe --require list-v2 --junit compatibility.xml
```

`suite` checks conditional writes, copies, batch deletes, checksums and versioning.
[More correctness checks](../correctness/).
