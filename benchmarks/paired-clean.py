import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from objelith import SERVER, with_objelith


def main():
    parser = argparse.ArgumentParser(description="Compare release cleanup of a versioned Objelith run")
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    builds = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}
    cpu, *others = sorted(os.sched_getaffinity(0))
    server_cpus = ",".join(map(str, others)) if others else None
    objects = 1101

    def run(work, endpoint, env):
        bucket = endpoint+"/clean-compare"

        def signed(*args):
            return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                            "--user", "anvil:objelith-secret", *args])

        signed("-X", "PUT", bucket)
        signed("-X", "PUT", "-d", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
               bucket+"?versioning")
        signed("-X", "PUT", "-d", "keep", bucket+"/sentinel")
        samples = []
        for pair in range(6):
            order = list(builds) if pair % 2 == 0 else list(reversed(builds))
            for name in order:
                path, report = subprocess.check_output([
                    builds["baseline"], "bench", "put", "--endpoint", endpoint, "--bucket", "clean-compare",
                    "--objects", str(objects), "--size", "16", "--concurrency", "32", "--output", work/"runs"
                ], env=env, text=True, stderr=subprocess.PIPE).splitlines()
                assert json.loads(report)["successful"] == objects, report
                prefix = f"s3anvil/{Path(path).name}/"
                first = f"{bucket}/{prefix}{0:016x}"
                signed("-X", "PUT", "-d", "second", first)
                signed("-X", "DELETE", first)
                before = signed("--get", "--data-urlencode", "prefix="+prefix, bucket+"?versions")
                assert b"<IsTruncated>true</IsTruncated>" in before, before[:500]
                usage = work/"usage"
                command = ["/usr/bin/time", "-f", "%U %S %M", "-o", usage, "taskset", "-c", str(cpu),
                           builds[name], "clean", path]
                start = time.monotonic()
                subprocess.run(command, env=env, capture_output=True, check=True)
                elapsed = time.monotonic() - start
                user, system, rss = (float(field) for field in usage.read_text().split())
                after = signed("--get", "--data-urlencode", "prefix="+prefix, bucket+"?versions")
                assert b"<Version>" not in after and b"<DeleteMarker>" not in after, after
                assert signed(bucket+"/sentinel") == b"keep"
                if pair:
                    samples.append(dict(pair=pair, tool=name, wall_s=elapsed, cpu_s=user+system,
                                        peak_rss_kib=rss, removed=objects+2))
                else:
                    subprocess.run([builds[name], "clean", path], env=env, capture_output=True, check=True)
        summary = {}
        for name in builds:
            rows = [sample for sample in samples if sample["tool"] == name]
            summary[name] = {}
            for metric in ("wall_s", "cpu_s", "peak_rss_kib"):
                values = [sample[metric] for sample in rows]
                summary[name][metric] = dict(median=statistics.median(values), min=min(values), max=max(values))
        hashes = {}
        for name, path in {**builds, "objelith": SERVER}.items():
            with path.open("rb") as binary:
                hashes[name] = hashlib.file_digest(binary, "sha256").hexdigest()
        data = dict(cpu=cpu, server_cpus=server_cpus, versions=objects+1, delete_markers=1,
                    sha256=hashes, summary=summary, samples=samples)
        args.out.write_text(json.dumps(data, indent=2)+"\n")
        print(json.dumps(summary))

    with_objelith(run, server_cpus=server_cpus)


if __name__ == "__main__":
    main()
