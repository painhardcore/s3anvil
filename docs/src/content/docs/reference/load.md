---
title: Load
description: Control rate, duration, concurrency, key choice and operation mix.
---

## How long and how fast

| Option | Meaning |
|---|---|
| `--concurrency 16` | Workers, each with one request in flight |
| `--duration 60` | Stop starting requests after 60 seconds. Running ones finish |
| `--requests 10000` | A fixed number of operations |
| `--rate 1000` | 1,000 requests per second in total |
| `--rate 100 --end-rate 1000` | A linear ramp over `--duration` |
| `--rate 1000 --burst-size 8` | The same average, in groups of eight |
| `--rate 1000 --poisson` | Random gaps between requests, with the same average |
| `--autoterm` | Stop once throughput is steady |
| `--bandwidth 104857600` | A total byte rate. `--agent-bandwidth` and `--worker-bandwidth` set smaller shares |

### With or without a rate

Without `--rate`, each worker sends its next request when the last one finishes. This shows maximum
throughput, but a slow server gets less load, which hides how bad its latency is.

With `--rate`, requests are due at fixed times and latency counts from the due time, including any
wait. If a worker is still busy when its next request is due, that arrival counts as missed. Use a
rate when you care about latency.

The timer has a resolution of 1 ms, so latency at a fixed rate can include up to 1 ms of its own delay.
`--trace` records when each request was due and when it was sent.

### Steady state

`--autoterm` stops when requests and bytes per second stay within 7.5% of their average for 15
seconds. Change that with `--autoterm-window` and `--autoterm-tolerance`. It gives up after 300
seconds unless you set `--duration`.

## Which keys

| `--key-order` | Keys read |
|---|---|
| `sequential` | In order. The default |
| `shuffled` | Each key once per pass, in random order |
| `random` | Uniform random |
| `zipfian` | A few keys get most of the reads |
| `latest` | Like `zipfian`, favoring the newest keys |
| `hotspot` | 80% of reads go to 20% of the keys |
| `exponential` | 95% of reads go to 1% of the keys |

Reading one key over and over mostly measures caches. `random` over many keys is a better default for
comparisons.

`--repeat 3` reads every key three times. `--dynamic` lets free workers take the next key.

## Mixed load

```sh
s3anvil bench mixed RUN --mix get=45,stat=30,put=15,delete=10 --live-keys 10000 --duration 60
```

`--mix` takes weights for `get`, `put`, `stat`, `list`, `range` and `delete`. The default is nine GETs
for each PUT. The split is exact, not approximate.

Deletes need `--live-keys N`. The phase then works on its own copy of the data, adding and removing
keys, and never holds more than N objects. Leave room for growth, because the phase stops if it runs
out. When it ends, s3anvil checks that the listing matches what it wrote and deleted.

`--sequence get,stat,get,put` repeats a fixed order instead. Use one worker if the order must be strict.

`--read-scope 0-499 --write-scope 500-999` keeps reads and writes on separate keys. Add `@0-1` to limit
a scope to some of the run's buckets.

### YCSB presets

```sh
s3anvil bench mixed RUN --ycsb a --requests 10000 --concurrency 4
```

| Preset | Mix | Keys |
|---|---|---|
| `a` | 50% read, 50% update | Zipfian |
| `b` | 95% read, 5% update | Zipfian |
| `c` | 100% read | Zipfian |
| `d` | 95% read, 5% insert | Newest first |
| `e` | 95% scan, 5% insert | Zipfian start, 1 to 100 keys |
| `f` | 50% read, 50% read-modify-write | Zipfian |

`d` and `e` need `--live-keys`. These follow the YCSB workloads but not its Java client, so don't
compare the numbers with YCSB's.

## Errors and timeouts

`--request-timeout-ms 5000` fails any operation that takes longer. `--read-retries 2` retries reads
after connection errors and temporary server errors, waiting 20 ms at first (`--retry-delay-ms`).
Latency includes the retries.

## First byte

`--ttfb` records when the first byte of the body arrives. `--first-object` does the same for the first
key of a listing.
