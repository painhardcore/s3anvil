import csv
import json
from pathlib import Path
import signal
import subprocess
import time
from xml.etree import ElementTree

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args], timeout=5)

    def verify_series(run, summary):
        paths = sorted(run.glob(f"trace-{summary['trace_id']}-*.tsv.zst"))
        assert paths, summary
        output = subprocess.check_output([CLI, "analyze-trace", *paths, "--series-ms", "1"],
                                         env=env, text=True, timeout=5)
        rows = list(csv.DictReader(output.splitlines()))
        for name in ("successful", "failed", "bytes"):
            assert sum(int(row[name]) for row in rows) == summary[name], (rows, summary)

    def inventory():
        return {node.text for node in ElementTree.fromstring(s3(endpoint+"/")).findall(".//{*}Bucket/{*}Name")}

    def requests(api):
        key = f'objelith_requests_total{{api="{api}",method="GET",code="200"}} '
        metrics = subprocess.check_output(["curl", "-fsS", endpoint+"/_metrics"], text=True, timeout=5)
        return next((int(line[len(key):]) for line in metrics.splitlines() if line.startswith(key)), 0)

    def verify_inventory(names, root):
        assert inventory() == set(names) | {"foreign"}
        for i, name in enumerate(names):
            listing = ElementTree.fromstring(s3(f"{endpoint}/{name}?list-type=2"))
            actual = {node.findtext("{*}Key"): int(node.findtext("{*}Size"))
                      for node in listing.findall(".//{*}Contents")}
            assert actual == {f"{root}{prefix}{n:012d}": 128 for n in range(i, 7, 2)}, actual

    def cancel_read(proc, reads):
        deadline = time.monotonic() + 5
        while requests("GetObject") - reads < 3:
            assert time.monotonic() < deadline and proc.poll() is None, "GET phase did not start"
            time.sleep(0.05)
        proc.send_signal(signal.SIGINT)

    s3("-X", "PUT", endpoint+"/foreign")
    s3("-X", "PUT", "-d", "keep", endpoint+"/foreign/sentinel")
    prefix = "directory/" * 32
    dataset = dict(managed_buckets=2, endpoint=endpoint, objects=7, size=128,
                   key_template=prefix+"{index}", key_width=12, concurrency=2, seed=1,
                   virtual_host=False, output=str(work/"runs"), load=dict(trace=True))
    scan = dict(op="list-scan", load=dict(list_page_size=2, trace=True))
    phases = ["put", scan, "get", "delete"]
    path = work/"cycle.json"
    runs = set()
    totals = []
    for cancel in (False, False, True):
        read = dict(op="get", load=dict(trace=True, duration_s=30, rate=5))
        steps = ["put", scan, read, "delete"] if cancel else phases
        path.write_text(json.dumps(dict(version=1, dataset=dataset, phases=steps, cleanup=True)))
        before = requests("ListBucket")
        reads = requests("GetObject")
        with subprocess.Popen([CLI, "run", path], env=env, text=True, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as proc:
            try:
                if cancel:
                    run = Path(proc.stdout.readline().strip())
                    first = [json.loads(proc.stdout.readline()) for _ in range(2)]
                    assert requests("ListBucket") - before == 4
                    names = [f"s3anvil-{run.name}-{i}" for i in range(2)]
                    verify_inventory(names, f"s3anvil/{run.name}/")
                    cancel_read(proc, reads)
                output, error = proc.communicate(timeout=10)
            finally:
                if proc.poll() is None:
                    proc.kill()
        lines = output.splitlines()
        if not cancel:
            run = Path(lines.pop(0))
        assert run not in runs
        runs.add(run)
        reports = list(map(json.loads, lines))
        if cancel:
            assert proc.returncode and reports[-1]["interrupted"], (reports, error)
            assert reports[-1]["unaccounted"] == 0 and reports[-1]["successful"] > 0
            reports = first + reports
        else:
            assert proc.returncode == 0, error
            assert [r["op"] for r in reports] == ["put", "list-scan", "get", "delete"]
            assert [r["successful"] for r in reports] == [7, 1, 7, 7]
            pages = requests("ListBucket") - before
            assert pages == 4, pages
            totals.append(dict(BINIT=2, PUT=reports[0]["successful"], LIST=pages,
                               GET=reports[2]["successful"], DEL=reports[3]["successful"], BDEL=2))
        for report in reports:
            if report["successful"]:
                verify_series(run, report)
        assert inventory() == {"foreign"} and s3(endpoint+"/foreign/sentinel") == b"keep"

    if binary := env.get("HSBENCH_BIN"):
        base = [binary, "-u", endpoint, "-bp", "reference-", "-op", prefix, "-n", "7",
                "-b", "2", "-t", "2", "-z", "128B", "-ri", "0.001", "-mk", "2"]
        path = work/"intervals.csv"
        subprocess.run([*base, "-m", "iplgdx", "-l", "2", "-o", path], env=env,
                       capture_output=True, check=True, timeout=30)
        with path.open() as stream:
            rows = list(csv.DictReader(stream))
        observed = [(int(r["Loop"]), r["Mode"], int(r["Ops"])) for r in rows if r["Inteval"] == "TOTAL"]
        assert observed == [(i, mode, n) for i, cycle in enumerate(totals) for mode, n in cycle.items()], observed
        for loop, mode, count in observed:
            partial = sum(int(r["Ops"]) for r in rows if r["Inteval"] != "TOTAL"
                          and int(r["Loop"]) == loop and r["Mode"] == mode)
            assert partial <= count, (loop, mode, partial, count)
        assert inventory() == {"foreign"}

        subprocess.run([*base, "-m", "ip"], env=env, capture_output=True, check=True, timeout=15)
        names = [f"reference-{i:012d}" for i in range(2)]
        verify_inventory(names, "")
        reads = requests("GetObject")
        with subprocess.Popen([*base, "-m", "g", "-l", "10000"], env=env,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
            try:
                cancel_read(proc, reads)
                assert proc.wait(timeout=5) != 0
            finally:
                if proc.poll() is None:
                    proc.kill()
        verify_inventory(names, "")
        subprocess.run([*base, "-m", "dx"], env=env, capture_output=True, check=True, timeout=15)
        assert inventory() == {"foreign"} and s3(endpoint+"/foreign/sentinel") == b"keep"
        print("Pinned HSBench cycle totals, inventory and interruption passed")


if __name__ == "__main__":
    with_objelith(exercise)
    print("Repeated bucket cycles, long keys, paged listings, interval totals and cancellation passed")
