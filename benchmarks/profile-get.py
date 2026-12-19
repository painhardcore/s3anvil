"""Measure single-core GET saturation and sample hot symbols on Linux."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from objelith import ROOT, SERVER, with_objelith


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--anvil", type=Path, default=os.environ.get("S3ANVIL_BIN", ROOT / "target/release/s3anvil"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--duration", default=8, type=int)
    parser.add_argument("--workers", nargs="+", type=int, default=[4, 64, 128])
    parser.add_argument("--objects", type=int, default=1)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    cli = args.anvil.resolve()
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 2 or min(args.duration, args.objects, *args.workers) < 1:
        parser.error("requires two CPUs and positive duration, object and worker counts")
    if args.out.exists():
        parser.error("choose a fresh output path")
    server = ",".join(map(str, cpus[1:]))
    hashes = {}
    for key, path in (("s3anvil", cli), ("objelith", SERVER)):
        with path.open("rb") as stream:
            hashes[key] = hashlib.file_digest(stream, "sha256").hexdigest()

    def profile(work, endpoint, env):
        env["LC_ALL"] = "C"

        def run(*cmd):
            return subprocess.check_output(cmd, cwd=work, env=env, text=True)

        run("curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
            "anvil:objelith-secret", "-X", "PUT", endpoint + "/profile")
        dataset = run(cli, "bench", "put", "--bucket", "profile", "--endpoint", endpoint,
                      "--size", "4096", "--objects", str(args.objects), "--output", work/"runs").splitlines()[0]

        def invocation(workers, duration):
            command = ["taskset", "-c", str(cpus[0]), cli, "bench", "get", dataset,
                       "--concurrency", str(workers), "--duration", str(duration)]
            if not args.verify:
                command.append("--size-only")
            return command

        samples = []
        for workers in args.workers:
            run(*invocation(workers, 1))
            command = invocation(workers, args.duration)
            start = time.monotonic()
            result = json.loads(run("perf", "stat", "-x", ";", "-o", "stats", "-e",
                                    "task-clock,cycles:u,cycles:k,context-switches", "--", *command))
            elapsed = time.monotonic() - start
            counters = {}
            for line in (work/"stats").read_text().splitlines():
                if ";" in line:
                    value, unit, event, *_ = line.split(";")
                    if event == "task-clock" and unit != "msec":
                        raise ValueError(f"unknown task-clock unit {unit}")
                    counters[event] = float(value)
            if result["successful"] != result["scheduled"] or result["bytes"] != result["successful"] * 4096:
                raise ValueError("incomplete GET profile")
            samples.append(dict(workers=workers, elapsed_s=elapsed, counters=counters, result=result,
                                one_core_utilization=counters["task-clock"] / (1000 * elapsed),
                                cpu_us_per_op=counters["task-clock"] * 1000 / result["successful"]))
        busiest = max(samples, key=lambda s: s["one_core_utilization"])
        command = invocation(busiest["workers"], args.duration)
        run("perf", "record", "-o", "perf.data", "-q", "-e", "cycles:u", "-F", "499", "--", *command)
        report = run("perf", "report", "-i", "perf.data", "--stdio", "--no-children", "--sort", "symbol",
                     "-F", "overhead,symbol", "--percent-limit", "1")
        return dict(sha256=hashes, cpu=cpus[0], server_cpus=server, kernel=platform.release(),
                    cpu_model=next(line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                                   if line.startswith("model name")),
                    duration_s=args.duration, objects=args.objects, size_only=not args.verify, payload_bytes=4096,
                    samples=samples, sampled_workers=busiest["workers"],
                    userspace_profile=[" ".join(line.split()) for line in report.splitlines()
                                       if "%" in line and not line.startswith("#")])

    result = with_objelith(profile, server_cpus=server)
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    for row in result["samples"]:
        print(row["workers"], row["one_core_utilization"], row["cpu_us_per_op"], row["result"]["ops_s"])


if __name__ == "__main__":
    main()
