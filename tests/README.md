# Tests

Unit tests run with `cargo test`. Everything in this directory drives the real binary against real
servers or HTTP fixtures on loopback. [COVERAGE.md](COVERAGE.md) lists what each test proves.

## Run one test

```sh
cargo build --release --locked
export S3ANVIL_BIN=target/release/s3anvil OBJELITH_BIN=/path/to/objelith
python3 tests/objelith.py
```

You need curl, OpenSSL and zstdcat. Without `OBJELITH_BIN`, the tests look for a release build in a
sibling `objelith` checkout.

## Run the release check

```sh
python3 tests/release.py
```

It runs formatting, Clippy, the unit tests and every fixture, and stops at the first failure. It needs
Linux, because one test fills a small tmpfs inside a private namespace. PyIceberg and PyArrow must be
installed for the Python in `ICEBERG_PYTHON`.

These variables turn on the optional parts:

| Variable | Adds |
|---|---|
| `SILO_BIN`, `MCLI_BIN` | MinIO extensions, and lifecycle tiering with restore |
| `MOTO_ARCHIVE_IMAGE` | Glacier upload and restore. Tested with `ghcr.io/getmoto/motoserver@sha256:1f9ebe4431bddafd6fbca49d5244a08f180635cf11e9e7c8373bf8b5407ba2bc` |
| `ICEBERG_REFERENCE_JAR`, `ICEBERG_JAVA` | Apache Iceberg's reference catalog |
| `COSBENCH_REFERENCE_CLI` | The original COSBench `release/cli.sh`. With `ICEBERG_JAVA` from a JDK, also its Java drivers |
| `HSBENCH_BIN` | Bucket cycles compared with [HSBench](https://github.com/markhpc/hsbench/blob/defdeb625939e20edf8d66da86a5a826646d364a/hsbench.go) |
| `S3ANVIL_TEST_SSH=1` | An agent over SSH, using a temporary `sshd` |

## Test a live provider

```sh
python3 tests/providers.py --help
```

This covers S3 Express, Glacier, KMS and hosted Iceberg catalogs. It costs money and needs your own
buckets. The KMS test writes one object, then checks that s3anvil notices a wrong key ID. It doesn't
test denied KMS permissions.

## Compare with Warp

[benchmarks/README.md](../benchmarks/README.md) explains the paired benchmark.
