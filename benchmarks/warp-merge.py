import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile

parser = argparse.ArgumentParser()
parser.add_argument("first", type=Path)
parser.add_argument("second", type=Path)
parser.add_argument("--warp", type=Path, required=True)
parser.add_argument("--anvil", type=Path, default=Path("target/release/s3anvil"))
parser.add_argument("--out", type=Path, required=True)
parser.add_argument("--repeats", type=int, default=8)
args = parser.parse_args()
if args.repeats < 1:
    parser.error("--repeats must be positive")

anvil, warp = args.anvil.resolve(), args.warp.resolve()
traces = [args.first.resolve(), args.second.resolve()]
cpu = min(os.sched_getaffinity(0))
env = dict(os.environ, GOMAXPROCS="1")
fields = ("successful", "failed", "bytes", "objects")


def summarize(path):
    rows = subprocess.check_output([anvil, "import-warp", path], text=True)
    return {entry["op"]: {f: entry[f] for f in fields}
            for entry in map(json.loads, rows.splitlines())}


expected = {}
for trace in traces:
    for op, counts in summarize(trace).items():
        sums = expected.setdefault(op, dict.fromkeys(fields, 0))
        for field in fields:
            sums[field] += counts[field] * args.repeats

samples = []
with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp)
    for pair in range(6):
        order = ["warp", "anvil"] if pair % 2 == 0 else ["anvil", "warp"]
        for tool in order:
            batch = traces * args.repeats
            merged = work/"merged.csv.zst"
            commands = {
                "warp": [warp, "merge", "--no-color", "--benchdata", work/"merged", *batch],
                "anvil": [anvil, "merge-warp", "--output", merged, *batch],
            }
            usage = work/"usage"
            timer = ["/usr/bin/time", "-f", "%e %U %S %M", "-o", usage, "taskset", "-c", str(cpu)]
            subprocess.run([*timer, *commands[tool]], check=True, stdout=subprocess.DEVNULL, env=env)
            assert summarize(merged) == expected
            elapsed, user, system, rss = map(float, usage.read_text().split())
            if pair:
                samples.append(dict(tool=tool, pair=pair, elapsed_s=elapsed, cpu_s=user+system,
                                    peak_rss_kib=rss, compressed_bytes=merged.stat().st_size))
            merged.unlink()

metrics = ("elapsed_s", "cpu_s", "peak_rss_kib", "compressed_bytes")
medians = {tool: {metric: statistics.median(s[metric] for s in samples if s["tool"] == tool)
                   for metric in metrics}
           for tool in ["warp", "anvil"]}
binaries = {name: hashlib.file_digest(path.open("rb"), "sha256").hexdigest()
            for name, path in [("warp", warp), ("anvil", anvil)]}
args.out.write_text(json.dumps(dict(cpu=cpu, repeats=args.repeats, totals=expected,
                                     samples=samples, medians=medians, sha256=binaries), indent=2)+"\n")
print(json.dumps(medians))
