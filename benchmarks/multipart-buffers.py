import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from objelith import SERVER, with_objelith

parser = argparse.ArgumentParser()
parser.add_argument("baseline", type=Path)
parser.add_argument("candidate", type=Path)
parser.add_argument("--out", type=Path, required=True)
parser.add_argument("--candidate-parts", type=int, choices=range(1, 9), default=1)
parser.add_argument("--candidate-request-checksum", choices=("when_required", "when_supported"))
parser.add_argument("--isolate-server", action="store_true")
parser.add_argument("--tls", action="store_true")
args = parser.parse_args()
builds = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}
cpus = sorted(os.sched_getaffinity(0))
if args.isolate_server and len(cpus) < 2:
    parser.error("--isolate-server needs at least two CPUs")
server_cpus = ",".join(map(str, cpus[1:])) if args.isolate_server else None


def exercise(work, endpoint, env):
    cpu = cpus[0]
    settings = {name: dict(env) for name in builds}
    if args.candidate_request_checksum:
        settings["baseline"]["AWS_REQUEST_CHECKSUM_CALCULATION"] = "when_supported"
        settings["candidate"]["AWS_REQUEST_CHECKSUM_CALCULATION"] = args.candidate_request_checksum
    trust = ["--cacert", env["AWS_CA_BUNDLE"]] if args.tls else []
    subprocess.run(["curl", "-fsS", *trust, "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                    "anvil:objelith-secret", "-X", "PUT", endpoint+"/multipart-perf"], check=True)
    records = []
    objects = 16
    size = 64 * 1024**2
    for pair in range(6):
        order = list(builds) if pair % 2 == 0 else list(reversed(builds))
        for tool in order:
            flags = ["bench", "multipart-put", "--endpoint", endpoint, "--bucket", "multipart-perf",
                     "--objects", str(objects), "--size", str(size), "--concurrency", "4",
                     "--output", str(work/"runs")]
            if tool == "candidate" and args.candidate_parts > 1:
                flags += ["--part-concurrency", str(args.candidate_parts)]
            usage = work/"usage"
            command = ["/usr/bin/time", "-f", "%U %S %M", "-o", usage, "taskset", "-c", str(cpu)]
            stdout = subprocess.check_output([*command, builds[tool], *flags], env=settings[tool], text=True)
            run, summary = stdout.splitlines()
            result = json.loads(summary)
            assert result["successful"] == objects and result["failed"] == 0 and result["bytes"] == objects * size, result
            user, system, rss = (float(field) for field in usage.read_text().split())
            if pair:
                records.append(dict(pair=pair, tool=tool, operations_s=result["ops_s"],
                                    cpu_s=user+system, peak_rss_kib=rss, p99_us=result["p99_us"],
                                    successful=objects, bytes=result["bytes"], failed=result["failed"]))
            else:
                verified = subprocess.check_output([builds["baseline"], "test", run, "--concurrency", "4"],
                                                   env=env, text=True)
                assert json.loads(verified)["bytes"] == objects * size
            subprocess.run([builds[tool], "clean", run], env=env, check=True)
    medians = {}
    for tool in builds:
        rows = [r for r in records if r["tool"] == tool]
        medians[tool] = {field: statistics.median(r[field] for r in rows)
                         for field in ("operations_s", "cpu_s", "peak_rss_kib", "p99_us")}
    digests = {}
    for name, path in {**builds, "objelith": SERVER}.items():
        with path.open("rb") as binary:
            digests[name] = hashlib.file_digest(binary, "sha256").hexdigest()
    args.out.write_text(json.dumps(dict(cpu=cpu, server_cpus=server_cpus, objects=objects,
                                       size=size, concurrency=4, sha256=digests, tls=args.tls,
                                       candidate_parts=args.candidate_parts,
                                       request_checksum={name: config.get("AWS_REQUEST_CHECKSUM_CALCULATION")
                                                         for name, config in settings.items()},
                                       results=records, medians=medians), indent=2)+"\n")
    print(json.dumps(medians))


with_objelith(exercise, tls=args.tls, server_cpus=server_cpus)
