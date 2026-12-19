---
title: Compatibility and known gaps
description: What s3anvil 1.0 was tested against, and what nobody has tested yet.
---

## Tested

s3anvil 1.0 is tested on Linux amd64 against:

- **objelith 1.0.1**, for almost everything
- **Silo**, a MinIO fork, for the MinIO extensions, archive restore and Signature V2
- **Moto**, for Glacier restore
- **Apache Iceberg's reference REST server**, with results checked by PyIceberg
- **COSBench's original CLI and Java drivers**
- **HSBench, Warp 1.8.2 and s3tester 3.2.0**, for formats and results they share with s3anvil

[`tests/COVERAGE.md`](https://github.com/painhardcore/s3anvil/blob/master/tests/COVERAGE.md) lists the
test behind each feature.

## Not tested yet

| Feature | Checked so far | Missing |
|---|---|---|
| Any live AWS service | Local servers and emulators | Runs against AWS itself |
| S3 Express append | A local HTTP fixture | A directory bucket |
| Glacier restore | Moto | An AWS archive bucket |
| SSE-KMS | objelith | A cloud KMS, and a key it must refuse |
| Agents on separate hosts | SSH to the same machine | Two or more machines, with dropped connections |
| `sha512`, `md5cs` and `xxh*` checksums | A local HTTP fixture. objelith and Silo reject them | A server that accepts them |
| Hosted Iceberg catalogs | The reference server | A hosted catalog |
| macOS and Windows | Nothing | Everything |

If you run one of these, please [open an issue](https://github.com/painhardcore/s3anvil/issues) and say
how it went.

## Not supported

- S3 over RDMA and GPU memory. Warp and elbencho have RDMA or GPU options.
- File systems and block devices. Use elbencho or fio.
- Checks of bucket policies, lifecycle rules, notifications and IAM. `capabilities` only reports whether
  they are configured. Use the Ceph s3-tests or MinIO Mint for those.
