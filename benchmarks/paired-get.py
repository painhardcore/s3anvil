import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from objelith import SERVER, with_objelith


def main():
    parser = argparse.ArgumentParser(description="Compare two releases on signed GETs against Objelith")
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--duration", type=int, default=3)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--client-cpus", type=int, default=1)
    parser.add_argument("--size", type=int, default=4096)
    parser.add_argument("--objects", type=int, default=1)
    parser.add_argument("--key-order", choices=("sequential", "random", "shuffled"), default="sequential")
    parser.add_argument("--byte-range", metavar="FIRST-LAST")
    parser.add_argument("--verify", action="store_true", help="Verify each byte against the seeded payload")
    parser.add_argument("--isolate-server", action="store_true")
    args = parser.parse_args()
    if min(args.pairs, args.duration, args.concurrency, args.size, args.objects) < 1:
        parser.error("--pairs, --duration, --concurrency, --objects and --size must be positive")
    if args.out.exists():
        parser.error("choose a fresh output file")
    operation = "get"
    expected_bytes = args.size
    if args.byte_range is not None:
        try:
            first, last = map(int, args.byte_range.split("-"))
            if not 0 <= first <= last < args.size:
                raise ValueError
        except ValueError:
            parser.error("--byte-range requires inclusive FIRST-LAST within the object")
        expected_bytes = last - first + 1
        operation = "range"
    cpus = sorted(os.sched_getaffinity(0))
    available = len(cpus) - int(args.isolate_server)
    if not 1 <= args.client_cpus <= available:
        parser.error(f"--client-cpus must be in 1..{available} for this CPU affinity")
    client_cpus = ",".join(map(str, cpus[:args.client_cpus]))
    server_cpus = ",".join(map(str, cpus[args.client_cpus:])) if args.isolate_server else None

    builds = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}

    def run(work, endpoint, env):
        subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                        "anvil:objelith-secret", "-X", "PUT", endpoint+"/compare"], check=True)
        dataset = subprocess.check_output([
            builds["baseline"], "bench", "put" if args.size <= 64 * 1024**2 else "multipart-put",
            "--endpoint", endpoint, "--bucket", "compare",
            "--objects", str(args.objects), "--size", str(args.size), "--output", work/"runs"
        ], text=True, env=env).splitlines()[0]
        samples = []
        usage = work/"usage"
        for pair in range(args.pairs+1):
            order = list(builds) if pair % 2 == 0 else list(reversed(builds))
            for tool in order:
                cmd = ["/usr/bin/time", "-f", "%U %S %M", "-o", usage, "taskset", "-c", client_cpus,
                       builds[tool], "bench", operation, dataset, "--duration",
                       str(args.duration), "--concurrency", str(args.concurrency)]
                if args.byte_range is not None:
                    cmd += ["--byte-range", args.byte_range]
                if args.key_order != "sequential":
                    cmd += ["--key-order", args.key_order]
                if not args.verify:
                    cmd.append("--size-only")
                report = json.loads(subprocess.check_output(cmd, env=env, text=True))
                if (report["successful"] <= 0 or report["scheduled"] != report["successful"]
                        or report["interrupted"] or report["first_error"] or report["retried"]
                        or report["bytes"] != expected_bytes * report["successful"]
                        or report["elapsed_s"] < args.duration):
                    raise ValueError(f"{tool} did not complete the configured workload: {report}")
                user, system, rss = (float(field) for field in usage.read_text().split())
                if pair:
                    samples.append(dict(pair=pair, tool=tool, ops_s=report["ops_s"], successful=report["successful"],
                                        bytes=report["bytes"], failed=report["failed"], p95_us=report["p95_us"],
                                        p99_us=report["p99_us"], cpu_us_op=(user+system)*1e6/report["successful"],
                                        peak_rss_kib=rss))
        summary = {}
        for tool in builds:
            rows = [sample for sample in samples if sample["tool"] == tool]
            for metric in ("ops_s", "cpu_us_op", "peak_rss_kib", "p95_us", "p99_us"):
                values = [sample[metric] for sample in rows]
                summary.setdefault(tool, {})[metric] = dict(median=statistics.median(values), min=min(values), max=max(values))
        digests = {}
        for name, path in {**builds, "objelith": SERVER}.items():
            with path.open("rb") as binary:
                digests[name] = hashlib.file_digest(binary, "sha256").hexdigest()
        data = dict(cpu=cpus[0], client_cpus=client_cpus, machine=platform.machine(), available_cpus=len(cpus), server_cpus=server_cpus,
                    load_average=os.getloadavg(), duration_s=args.duration, pairs=args.pairs,
                    payload_bytes=args.size, byte_range=args.byte_range, workers=args.concurrency,
                    verify=args.verify, objects=args.objects, key_order=args.key_order, sha256=digests,
                    summary=summary, samples=samples)
        args.out.write_text(json.dumps(data, indent=2)+"\n")
        print(json.dumps(summary))

    with_objelith(run, server_cpus=server_cpus)


if __name__ == "__main__":
    main()
