---
title: Signing, encryption and checksums
description: Use customer keys, KMS, checksums, custom signed headers and legacy signatures.
---

## Credentials

s3anvil uses the standard AWS credential chain and never writes credentials to disk.
`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN` work, with `AWS_ENDPOINT_URL_STS` for your own STS.

## Encryption

Choose one when you create the run. Reads then check that the server reports the same encryption.

| Option | Meaning |
|---|---|
| `--sse-s3` | Keys managed by the server |
| `--sse-kms-key-id KEY` | A KMS key |
| `--sse-c` | Your own key, from `S3ANVIL_SSE_CUSTOMER_KEY` (32 bytes, base64). Needs HTTPS |

Set the customer key on every machine that reads or writes the objects. The manifest never stores it.

## Checksums

`--checksum sha256` sends a checksum the server must verify, and reads check the stored value.

| Kind | Values |
|---|---|
| Widely supported | `crc32`, `crc32c`, `crc64nvme`, `sha1`, `sha256` |
| Whole-object CRC for multipart | `crc32-fo`, `crc32c-fo`, `crc64nvme` |
| Content-MD5 on upload | `md5` |
| Newer, few servers accept them | `sha512`, `md5cs`, `xxh64`, `xxh3`, `xxh128` |

## Custom signed headers

```sh
export S3ANVIL_SIGNED_OPTIONS='{"headers":{"x-amz-meta-class":"trial"},"query":{"x-tenant":"a b"}}'
s3anvil bench get RUN --signed-options
```

You can sign `x-amz-meta-*`, other `x-` headers outside `x-amz-`, `content-type`,
`content-disposition`, `cache-control` and StorageGRID's `consistency-control`. The variable must be the
same on every agent. Reports record a fingerprint and not the values.

## Signature V2

`--signature-v2` signs GET, PUT, HEAD and range requests the old way, for endpoints that need it.
Setup and cleanup still use V4.

## Which client sends the requests

GET, PUT, HEAD and range requests use a small built-in HTTP client. Multipart uploads and everything
else use the AWS SDK. Pass `--sdk` to send the first group through the SDK too, if you want to measure
what an SDK application would see.
