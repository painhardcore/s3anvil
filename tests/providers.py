import argparse
import json
from pathlib import Path
import subprocess
import tempfile

from objelith import CLI


def main():
    parser = argparse.ArgumentParser(description="Run acceptance checks on a configured provider")
    parser.add_argument("--output", type=Path, default=Path(".s3anvil"))
    providers = parser.add_subparsers(dest="provider", required=True)
    express = providers.add_parser("express")
    archive = providers.add_parser("archive")
    kms = providers.add_parser("kms")
    kms.add_argument("--key-id", required=True, help="Expected concrete KMS key ARN or ID")
    kms.add_argument("--wrong-key-id", required=True, help="Different expected ID for the negative read check")
    for provider in (express, archive, kms):
        provider.add_argument("--bucket", required=True)
        provider.add_argument("--endpoint")
        provider.add_argument("--region", default="us-east-1")
    archive.add_argument("--wait", type=int, default=86400)
    iceberg = providers.add_parser("iceberg")
    iceberg.add_argument("--endpoint", required=True)
    iceberg.add_argument("--warehouse", required=True)
    iceberg.add_argument("--data-endpoint", required=True)
    iceberg.add_argument("--data-region", default="us-east-1")
    args = parser.parse_args()

    def invoke(*command, timeout=60):
        return subprocess.run([CLI, *command], text=True, capture_output=True, timeout=timeout)

    def checked(result):
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or f"CLI exited {result.returncode}")
        return result.stdout.splitlines()

    def phase(*command, operations=1, expected_bytes=None, timeout=60):
        summary = json.loads(checked(invoke(*command, timeout=timeout))[-1])
        assert summary["successful"] == operations and summary["failed"] == 0, summary
        if expected_bytes is not None:
            assert summary["bytes"] == expected_bytes, summary

    if args.provider == "iceberg":
        setup = ["iceberg", "prepare", "--endpoint", args.endpoint, "--warehouse", args.warehouse,
                 "--tables", "1", "--views", "--data-endpoint", args.data_endpoint,
                 "--data-region", args.data_region]
    else:
        setup = ["bench", "put", "--bucket", args.bucket, "--region", args.region,
                 "--objects", "1", "--size", "4096"]
        if args.endpoint:
            setup += ["--endpoint", args.endpoint]
        if args.provider == "archive":
            setup += ["--archive-class", "glacier"]
        elif args.provider == "kms":
            ids = [args.key_id, args.wrong_key_id]
            if any(not key.strip() or key.startswith("alias/") or ":alias/" in key for key in ids):
                parser.error("KMS identity checks require concrete key IDs or ARNs")
            if len({key.rsplit(":key/", 1)[-1] for key in ids}) < 2:
                parser.error("KMS identity checks need different expected key IDs")
            setup += ["--sse-kms-key-id", args.key_id]
        elif not args.bucket.endswith("--x-s3"):
            parser.error("express requires an existing S3 directory bucket")

    prepared = invoke(*setup, "--output", args.output)
    initial = prepared.stdout.splitlines()
    run = Path(initial[0]) if initial else None
    try:
        checked(prepared)
        if args.provider == "iceberg":
            phase("iceberg", "catalog-views", run, "--requests", "3", operations=3)
            phase("iceberg", "catalog-view-commits", run)
            phase("iceberg", "catalog-append", run)
            phase("iceberg", "catalog-plan", run, "--require-scan-files")
        elif args.provider == "kms":
            phase("test", run, expected_bytes=4096)
            phase("bench", "stat", run)
            with tempfile.TemporaryDirectory() as temp:
                wrong = json.loads((run/"manifest.json").read_text())
                wrong["sse_kms_key_id"] = args.wrong_key_id
                (Path(temp)/"manifest.json").write_text(json.dumps(wrong))
                negative = invoke("test", temp)
                result = json.loads(negative.stdout.splitlines()[-1])
                if not negative.returncode or result["failed"] != 1 or "different SSE-KMS key ID" not in (result["first_error"] or ""):
                    raise RuntimeError("expected a KMS key identity mismatch")
        elif args.provider == "express":
            phase("test", run, expected_bytes=4096)
            phase("bench", "append", run, expected_bytes=4096)
        else:
            phase("bench", "stat", run)
            cold = invoke("test", run)
            summary = json.loads(cold.stdout.splitlines()[-1])
            assert cold.returncode and summary["failed"] == 1 and "InvalidObjectState" in summary["first_error"], summary
            phase("bench", "restore", run, "--restore-wait", str(args.wait), timeout=args.wait + 120)
            phase("test", run, expected_bytes=4096)
    finally:
        if run is not None:
            checked(invoke("clean", run))
    print(f"{args.provider} provider acceptance passed")


if __name__ == "__main__":
    main()
