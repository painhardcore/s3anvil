import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from objelith import ROOT, SERVER, with_objelith

parser = argparse.ArgumentParser()
parser.add_argument("--warp", required=True, type=Path)
parser.add_argument("--out", required=True, type=Path)
args = parser.parse_args()
warp = args.warp.resolve()
anvil = ROOT/"target/release/s3anvil"


def benchmark(work, endpoint, env):
    subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                    "anvil:objelith-secret", "-X", "PUT", endpoint+"/compare"], check=True)
    env.update(WARP_HOST=endpoint.removeprefix("http://"), WARP_ACCESS_KEY="anvil",
               WARP_SECRET_KEY="objelith-secret", GOMAXPROCS="1")
    cpu = min(os.sched_getaffinity(0))
    def run(*cmd):
        return subprocess.check_output(cmd, cwd=work, env=env, text=True)
    manifest = run(anvil, "bench", "put", "--endpoint", endpoint, "--bucket", "compare",
                   "--objects", "1", "--output", str(work/"runs")).splitlines()[0]
    samples = []
    for pair in range(6):
        for tool in (["warp", "anvil"] if pair % 2 == 0 else ["anvil", "warp"]):
            timed = ["/usr/bin/time", "-f", "%U %S %M", "-o", "usage", "taskset", "-c", str(cpu)]
            if tool == "warp":
                run(*timed, warp, "get", "--bucket=compare", "--list-existing", "--noclear",
                    "--lookup=path", "--concurrent=4", "--region=us-east-1", "--duration=3s",
                    "--objects=1", "--obj.size=4KiB", "--benchdata=sample", "--no-color")
                data = json.loads(run("zstdcat", "sample.json.zst"))["by_op_type"]["GET"]
                assert data["total_errors"] == 0 and data["total_bytes"] == 4096 * data["total_requests"]
                n = data["total_requests"]
                elapsed = (datetime.fromisoformat(data["end_time"])-datetime.fromisoformat(data["start_time"])).total_seconds()
                rate = n/elapsed
            else:
                data = json.loads(run(*timed, anvil, "bench", "get", manifest, "--concurrency", "4",
                                      "--size-only", "--requests", "16000"))
                n, rate = data["successful"], data["ops_s"]
                assert n == 16000 and data["failed"] == 0 and data["bytes"] == n*4096
            user, system, rss = (work/"usage").read_text().split()
            if pair:
                samples.append(dict(tool=tool,pair=pair,successful=n, ops_s=rate,
                                    process_cpu_seconds=float(user)+float(system),peak_rss_kib=int(rss)))
    report = dict(machine=platform.uname()._asdict(), cpu=cpu,
                  warp=run(warp,"--version").strip(), rust=run("rustc","-V").strip(),
                  objelith=str(SERVER), workload="single hot key, 4096 bytes, 4 workers, signed HTTP, length verification, aggregate stats",
                  samples=samples)
    args.out.write_text(json.dumps(report,indent=2)+"\n")
    for tool in ["warp", "anvil"]:
        rates=[s["ops_s"] for s in samples if s["tool"] == tool]
        print(tool, "median",statistics.median(rates),"range",min(rates),max(rates))


with_objelith(benchmark)
