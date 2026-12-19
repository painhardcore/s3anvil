---
title: Install
description: Download a binary or build s3anvil from source.
---

## Download a binary

Each [release](https://github.com/painhardcore/s3anvil/releases) has archives for Linux on amd64 and
arm64, with checksums. Unpack one and put `s3anvil` on your `PATH`.

Releases are tested on Linux amd64. The arm64 build compiles in CI but doesn't go through the full
test suite.

## Build from source

You need a current stable Rust toolchain, a C compiler and CMake.

```sh
cargo install --locked --git https://github.com/painhardcore/s3anvil
```

## Permissions

A benchmark run needs to list the bucket and to get, put and delete objects under its own prefix.
`clean` also lists versions and aborts multipart uploads. `--managed-buckets` needs permission to
create and delete buckets.

## TLS with a private CA

Set `AWS_CA_BUNDLE` to a PEM file to trust your own certificate authority.
