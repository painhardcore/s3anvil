# Contributing

Bug reports and pull requests are welcome. For a new feature, open an issue first so we can agree on
the approach.

## Build and test

You need stable Rust, a C compiler, CMake, Python 3 and curl. The integration tests start a real
[objelith](https://github.com/painhardcore/objelith/releases) server, so point `OBJELITH_BIN` at its
binary.

```sh
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
cargo build --release --locked
OBJELITH_BIN=/path/to/objelith S3ANVIL_BIN=target/release/s3anvil python3 tests/objelith.py
```

Run the test that covers your change. [tests/README.md](tests/README.md) explains the others and the
full release check.

## Docs

The website lives in `docs/` and uses [Bun](https://bun.sh).

```sh
cd docs && bun install --frozen-lockfile && bun run dev
```

## Reporting a security problem

Please use [private vulnerability reporting](https://github.com/painhardcore/s3anvil/security/advisories/new)
instead of a public issue.
