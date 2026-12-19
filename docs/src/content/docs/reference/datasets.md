---
title: Datasets
description: Choose object counts, sizes, names and buckets, or use data you already have.
---

`bench put`, `bench multipart-put` and the other commands that create a run share these options. The
manifest stores them, so later commands don't need them.

## Sizes

| Option | Result |
|---|---|
| `--size 65536` | Every object is 64 KiB. The default is 4 KiB |
| `--random-size --size 1048576` | Random sizes up to 1 MiB, more small ones than large |
| `--min-size 1024 --size 65536` | Uniform between the two |
| `--size-weights 4096:80,1048576:20` | 80% are 4 KiB and 20% are 1 MiB |
| `--size-weights ranges:4096:80,8192:20` | Weighted ranges. Each number is an exclusive upper bound |

Single uploads go up to 64 MiB. Multipart objects can have 10,000 parts. `--zero-payload` writes
zeros, which shows what compression does for a server.

The same `--seed` gives the same sizes and contents.

## Names

Objects get hexadecimal names under the run's prefix. `--key-template 'logs/day-{index}.dat'
--key-width 6` gives names like `logs/day-000042.dat`. `--prefix-per-worker` puts each worker's keys
in its own directory.

## Buckets

| Option | Result |
|---|---|
| `--bucket NAME` | Use an existing bucket |
| `--additional-bucket NAME` | Spread keys over more existing buckets. Repeat it for each one |
| `--managed-buckets N` | Create N buckets, and delete them with `clean` |

If something else writes to a managed bucket, `clean` leaves the bucket and those objects alone.

## Endpoints

| Option | Result |
|---|---|
| `--endpoint 'http://node{1...4}:9000'` | Four nodes |
| `--endpoint file:hosts.txt` | One URL or range per line |
| `--peer-endpoint URL` | One more node serving the same bucket |
| `--resolve-endpoints` | One endpoint per DNS address |
| `--observe-endpoint URL` | Where `atomic` sends its checking reads |

Without `--endpoint`, s3anvil talks to AWS in `--region`. `--interface eth1` binds S3 connections to a
network interface on Linux. `--virtual-host` puts the bucket name in the host name.

## Existing data

```sh
s3anvil discover --bucket photos --prefix 2026/ --limit 10000
s3anvil bench get RUN --size-only --duration 60
```

`discover` lists your objects and creates a read-only run. s3anvil doesn't know what your objects
should contain, so it can only check their length.

| Option | Result |
|---|---|
| `--flat` | Skip nested paths |
| `--versions` | Include older versions |
| `--anonymous` | Send unsigned requests to a public bucket |
| `--tree paths.txt` | Take names and sizes from a file, without listing the bucket |

A tree file has lines such as `d logs` and `f 512 logs/day-000042.dat`, as in elbencho.

If s3tester wrote the objects, add `--s3tester-legacy` to `test`, `get` or `range` to check every byte.
