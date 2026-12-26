# s3anvil

**Benchmark S3 storage. Trust the bytes.**

s3anvil load tests any S3-compatible storage and checks every byte it returns. It is one binary, its
workloads are repeatable, and it **never touches data it didn't create**.

- **Compare servers** with the same seeded workload on each
- **Find the limit**: the highest request rate that still meets your latency target
- **Catch bugs**: wrong bytes, stale reads, torn overwrites, missing keys
- **Guard your CI** with pass or fail budgets and JUnit output
- **Reuse your tests**: runs Warp YAML and COSBench XML, and replays recorded traffic

## Try it

You need an S3 server. This starts [objelith](https://github.com/painhardcore/objelith) in Docker:

```sh
docker run -d -p 9000:9000 -e OBJELITH_ACCESS_KEY=admin \
  -e OBJELITH_SECRET_KEY=change-me-please ghcr.io/painhardcore/objelith
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-me-please
```

```sh
RUN=$(s3anvil bench put --endpoint http://127.0.0.1:9000 --managed-buckets 1 \
  --objects 2000 --size 65536 | head -n 1)
s3anvil bench get $RUN --duration 30 --concurrency 16 --key-order random
s3anvil serve $RUN    # browse the results
s3anvil clean $RUN    # remove everything it created
```

## Install

Download a [release](https://github.com/painhardcore/s3anvil/releases) for Linux, or build it:

```sh
cargo install --locked --git https://github.com/painhardcore/s3anvil
```

## Performance

A load generator should outrun the server it tests. From one CPU core, s3anvil sends up to 5× as many
small requests as Warp. Multipart uploads are no faster.

![Throughput and CPU per request for s3anvil relative to Warp](docs/src/assets/warp-chart.svg)

[Method, raw data and where s3anvil doesn't win](https://painhardcore.github.io/s3anvil/next/project/benchmarks/)

## How it compares

| | s3anvil | [Warp](https://github.com/minio/warp) | [elbencho](https://github.com/breuner/elbencho) |
|---|---|---|---|
| Checks downloaded bytes | Every byte, by default | Length, contents only in `atomic` | Optional, `--verify` |
| Existing data in the bucket | Left alone | Wiped, unless you opt out | No automatic wipe |
| Fixed request rate | Yes, latency includes queueing | Yes, latency excludes queueing | No, only bytes per second per thread |
| Finds the highest rate for a latency target | Yes | No | No |
| Consistency checks under concurrent writes | Yes | Yes | No |
| Replays recorded traffic | Yes | No | No |
| Several machines | Over SSH | Yes | Yes |
| CPU cores per process | One, plus other cores to hash large PUTs. Add agents for more | All | All |
| Iceberg catalogs | Yes | Yes, alpha | No |
| S3 over RDMA, GPU memory | No | Both, separate build | Both, RDMA needs a plugin build |
| Files and block devices | No | No | Yes |
| Platforms | Linux | Linux, macOS, Windows, FreeBSD | Linux, macOS, Windows without S3 |

Compared with the source of Warp 1.8.2 and elbencho 3.4.3, December 2026.

## Docs

**[painhardcore.github.io/s3anvil](https://painhardcore.github.io/s3anvil/)** has guides, every option
and the benchmark method. Version 1.1 is tested on Linux amd64 against local servers. Read the
[known gaps](https://painhardcore.github.io/s3anvil/next/project/compatibility/) before you rely on it
with AWS-only features.

[Contributing](CONTRIBUTING.md) · [Apache 2.0](LICENSE)
