import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile


def measure(probe, pairs, client, receivers):
    server = ",".join(map(str, receivers))
    samples = []
    for pair in range(1, pairs + 1):
        for connections in ([1, 4] if pair % 2 else [4, 1]):
            sink = subprocess.Popen(["taskset", "-c", server, probe, "receive", str(connections)],
                                    stdout=subprocess.PIPE, text=True)
            try:
                address = sink.stdout.readline().strip()
                sent, elapsed = subprocess.check_output([
                    "taskset", "-c", str(client), probe, "send", str(connections), address
                ], text=True, timeout=15).split()
                assert int(sent) == int(sink.communicate(timeout=10)[0]) and sink.returncode == 0
            finally:
                if sink.poll() is None:
                    sink.kill()
                    sink.wait()
            samples.append(dict(pair=pair, connections=connections, sent=int(sent), seconds=float(elapsed),
                                bytes_s=int(sent) / float(elapsed)))
    summary = {}
    for n in (1, 4):
        values = [sample["bytes_s"] for sample in samples if sample["connections"] == n]
        summary[n] = dict(median=statistics.median(values), minimum=min(values), maximum=max(values))
    return dict(client_cpu=client, server_cpus=receivers, digest=hashlib.sha256(probe.read_bytes()).hexdigest(),
                samples=samples, summary=summary)


def main():
    parser = argparse.ArgumentParser(description="Measure local TCP transfer on one sender CPU")
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    client, *receivers = sorted(os.sched_getaffinity(0))
    if not receivers or args.pairs < 1:
        parser.error("at least two CPUs and a positive pair count are required")
    with tempfile.TemporaryDirectory() as work:
        probe = Path(work)/"probe"
        source = Path(__file__).with_suffix(".rs")
        subprocess.run(["rustc", "--edition", "2024", "-O", source, "-o", probe], check=True)
        result = measure(probe, args.pairs, client, receivers)
    args.out.write_text(json.dumps(result, indent=2)+"\n")
    print(json.dumps(result["summary"]))


if __name__ == "__main__":
    main()
