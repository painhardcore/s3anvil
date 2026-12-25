---
title: Compare two servers
description: Run the same workload against two S3 servers and compare throughput and latency.
---

You're choosing between two servers, or checking an upgrade. Run the same workload on both with the
same seed, then compare the result files.

## Use one script for both

```sh
#!/bin/sh
# bench.sh ENDPOINT DIRECTORY
set -eu
RUN=$(s3anvil bench put --endpoint "$1" --managed-buckets 1 --output "$2" \
  --objects 10000 --size 65536 --concurrency 32 | head -n 1)
s3anvil bench get "$RUN" --key-order random --duration 60 --concurrency 32 --size-only
s3anvil bench get "$RUN" --key-order random --duration 60 --concurrency 32 --rate 1000 --size-only
s3anvil clean "$RUN"
```

```sh
./bench.sh http://old-server:9000 old
./bench.sh http://new-server:9000 new
```

## Compare the results

```sh
s3anvil compare old/*/Get-FIRST.json new/*/Get-FIRST.json
```

`compare` prints both rates, both latency distributions and their ratios. It refuses to compare runs
whose workload settings differ.

## Get numbers you can trust

- **Run the client on another machine.** If client and server share CPUs, you measure both.
- **Compare latency at the same rate.** Without `--rate`, the faster server also gets more load, so
  its latency isn't comparable. That is why the script runs twice.
- **Use data larger than the server's memory** if you want to measure disks and not the page cache.
- **Run at least a minute, and more than once.** Alternate the servers between repeats.
- **Check that the client isn't the limit.** s3anvil uses one CPU core per process, plus the
  others to hash large PUTs. If they are full, [add agents](../distributed/). Large PUTs need the most
  CPU on machines without SHA extensions (`sha_ni` in `/proc/cpuinfo`).
