import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import time
from threading import Event, Thread
from urllib.parse import urlsplit
from xml.etree import ElementTree

from objelith import CLI, interrupt, with_objelith


def mutation_faults(work, source, env):
    run = work/"faults"
    run.mkdir()
    dataset = json.loads((source/"manifest.json").read_text())
    dataset["objects"] = 1
    released = Event()
    observed = []
    stored = {}

    class Endpoint(BaseHTTPRequestHandler):
        def finish_response(self, status, body=b""):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.finish_response(200, b"<DeleteResult><Error><Key>one</Key><Code>AccessDenied</Code></Error></DeleteResult>")

        def do_PUT(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            key = urlsplit(self.path).path.split("/", 2)[2]
            observed.append(key)
            if len(observed) == 1 or fault in ("inventory", "committed", "corrupt"):
                stored[key] = body
            if len(observed) == 1 or fault == "inventory":
                self.finish_response(200)
            elif fault == "timeout":
                released.wait(5)
            else:
                self.finish_response(503, b"<Error><Code>SlowDown</Code></Error>")

        def do_DELETE(self):
            key = urlsplit(self.path).path.split("/", 2)[2]
            observed.append(key)
            if fault != "visible":
                del stored[key]
            self.finish_response(503, b"<Error><Code>SlowDown</Code></Error>")

        def do_HEAD(self):
            key = urlsplit(self.path).path.split("/", 2)[2]
            observed.append(key)
            if key not in stored:
                self.finish_response(404)
            else:
                self.send_response(200)
                self.send_header("Content-Length", "4096")
                self.end_headers()

        def do_GET(self):
            if fault == "sweep":
                time.sleep(0.04)
            if "list-type=2" in self.path:
                keys = [observed[0]] if fault == "inventory" else stored
                items = "".join(f"<Contents><Key>{key}</Key><Size>4096</Size></Contents>" for key in keys)
                self.finish_response(200, f"<ListBucketResult>{items}<IsTruncated>false</IsTruncated></ListBucketResult>".encode())
            else:
                key = urlsplit(self.path).path.split("/", 2)[2]
                observed.append(key)
                if fault != "sweep" and key not in stored:
                    self.finish_response(404, b"<Error><Code>NoSuchKey</Code></Error>")
                else:
                    self.finish_response(200, stored[key] if fault == "committed" else bytes(4096))

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as endpoint:
        dataset["endpoint"] = f"http://127.0.0.1:{endpoint.server_port}"
        (run/"manifest.json").write_text(json.dumps(dataset))
        server = Thread(target=endpoint.serve_forever)
        server.start()
        try:
            result = subprocess.run([CLI, "bench", "delete", run, "--delete-batch-size", "2"],
                                    env=env, text=True, capture_output=True, timeout=8)
            failed = json.loads(result.stdout)
            assert result.returncode and failed["failed"] == 1 and "AccessDenied" in failed["first_error"], failed
            for fault in ("rejection", "timeout", "inventory"):
                observed.clear()
                stored.clear()
                result = subprocess.run([CLI, "bench", "mixed", run, "--size-only", "--live-keys", "2",
                                         "--concurrency", "1", "--request-timeout-ms", "250",
                                         "--requests", "3", "--mix", "get=1,put=1"],
                                        env=env, text=True, capture_output=True, timeout=8)
                released.set()
                report = json.loads(result.stdout)
                assert result.returncode and report["first_error"], result
                if fault == "inventory":
                    assert report["successful"] == 3 and "missing live key" in report["first_error"], report
                else:
                    assert report["failed"] == 1 and observed[0] == observed[1] == observed[4] != observed[2] == observed[3], observed
                    if fault == "timeout":
                        assert "timed out" in report["first_error"], report
                released.clear()
            for fault in ("committed", "corrupt", "visible"):
                observed.clear()
                stored.clear()
                result = subprocess.run([CLI, "bench", "mixed", run, "--live-keys", "1", "--size-only",
                                         "--concurrency", "1", "--requests", "3", "--sequence", "delete,put,get"],
                                        env=env, text=True, capture_output=True, timeout=8)
                report = json.loads(result.stdout)
                assert result.returncode and report["unaccounted"] == 0, result
                assert observed[0] == observed[1] == observed[2], observed
                if fault == "visible":
                    assert len(observed) == 3 and report["cancelled"] == 2, report
                    assert "still visible" in report["first_error"], report
                else:
                    assert observed[3] == observed[4] != observed[0] and report["failed"] == 2, report
                    assert "effect was verified" in report["first_error"], report
                    if fault == "committed":
                        assert len(observed) == 6 and observed[5] == observed[4] and report["successful"] == 1, report
                    else:
                        assert len(observed) == 5 and report["cancelled"] == 1, report
            fault = "sweep"
            args = [CLI, "sweep", run, "--size-only", "--duration", "1", "--concurrency", "1"]
            sweep = subprocess.run([*args, "--rates", "2,100,200", "--max-p99-us", "400000"],
                                   text=True, capture_output=True, timeout=10, env=env)
            boundary = json.loads(sweep.stdout)["series"][0]
            assert sweep.returncode == 0 and boundary["consistent"], boundary
            assert boundary["last_pass"]["rate"] == 2 and boundary["first_fail"]["rate"] == 100
            assert [trial["passed"] for trial in boundary["trials"]] == [True, False, True, False]
            assert sum(t["retest"] for t in boundary["trials"]) == 2
            assert all((run/t["result"]).exists() for t in boundary["trials"])
            assert boundary["trials"][1]["miss_pct"] > 0
            failed = subprocess.run([*args, "--max-p99-us", "1000"], text=True, capture_output=True,
                                    timeout=8, env=env)
            assert failed.returncode and not json.loads(failed.stdout)["passed"]
        finally:
            released.set()
            endpoint.shutdown()
            server.join()


def agent_faults(work, run, env):
    wrapper = work/"ssh"
    wrapper.write_text("""#!/usr/bin/env python3
import json
import os
import subprocess

with subprocess.Popen([os.environ["TEST_CLI"], "agent"], stdout=subprocess.PIPE, text=True) as agent:
    print(agent.stdout.readline(), end="", flush=True)
    report = json.load(agent.stdout)
    assert agent.wait(timeout=10) == 0
    fault = os.environ["TEST_FAULT"]
    if fault == "lost":
        raise SystemExit(1)
    if fault == "skew":
        report["phase_start_unix_us"] += 60000000
    if fault == "no-clock":
        del report["phase_start_unix_us"]
    if fault == "secret":
        report["first_error"] = "AccessDenied: https://example/key?X-Amz-Signature=private"
    if fault == "duplicate":
        report["shard"] = 0
    if fault == "bytes":
        report["bytes"] += 1
    if fault == "operation":
        report["operation_latency_us"]["delete"] = report["operation_latency_us"].pop("get")
    if fault == "duration":
        report["elapsed_s"] = 0
    if fault == "histogram":
        report["latency_us"][0][1] += 1
    print(json.dumps(report))
""")
    wrapper.chmod(0o700)
    for fault, diagnostic in (("lost", "read result"), ("duplicate", "wrong shard"),
                              ("bytes", "completed bytes"), ("operation", "unexpected operation"),
                              ("duration", "invalid duration"), ("histogram", "histogram count")):
        test_env = dict(env, PATH=f"{work}:{env['PATH']}", TEST_CLI=str(CLI), TEST_FAULT=fault)
        partial = subprocess.run([CLI, "distributed", "mixed", run, "--live-keys", "100",
                                  "--requests", "100", "--agent", "local", "--agent", "fault"],
                                 env=test_env, capture_output=True, text=True, timeout=30)
        result = json.loads(partial.stdout)
        assert partial.returncode and diagnostic in result["first_error"], result
        assert result["unaccounted"] == result["successful"] == 50 and result["scheduled"] == 100

    for fault in ("skew", "no-clock", "secret"):
        result = subprocess.run([CLI, "distributed", "get", run, "--requests", "4", "--agent", "local",
                                 "--agent", "fault", "--max-start-skew-ms", "5000"],
                                env=dict(test_env, TEST_FAULT=fault), capture_output=True, text=True, timeout=10)
        report = json.loads(result.stdout)
        assert result.returncode and report["successful"] == 4 and report["unaccounted"] == 0, result
        if fault == "secret":
            assert "redacted" in report["first_error"] and "private" not in result.stdout+result.stderr
            assert all("private" not in file.read_text() for file in run.glob("distributed-Get-*.json"))
        else:
            assert "agent start skew" in report["first_error"]
            if fault == "skew":
                assert report["agent_start_spread_us"] > 5000000

    common = [CLI, "sweep", run, "--duration", "1", "--concurrency", "2",
              "--max-p99-us", "500000", "--agent", "local", "--agent"]
    normal = subprocess.run([*common, "local", "--rates", "4", "--trace", "--ttfb"],
                            env=env, capture_output=True, text=True, timeout=10)
    assert not normal.returncode, normal
    summary = json.loads(normal.stdout)
    assert summary["passed"] and summary["agents"] == 2
    trials = summary["series"][0]["trials"]
    assert [trial["retest"] for trial in trials] == [False, True]
    for trial in trials:
        report = json.loads((run/trial["result"]).read_text())
        assert trial["complete"] and report["agents"] == 2 and report["successful"] == 4
        assert len(list(run.glob(f"trace-{report['trace_id']}-*.tsv.zst"))) == 2
    lost = subprocess.run([*common, "fault", "--max-error-pct", "100", "--max-miss-pct", "100"],
                          env=dict(test_env, TEST_FAULT="lost"), capture_output=True, text=True, timeout=10)
    assert lost.returncode, lost
    failed = json.loads(lost.stdout)
    series, = failed["series"]
    trial, = series["trials"]
    assert not failed["passed"] and not series["consistent"] and not trial["complete"]
    assert series["first_fail"] is None and series["last_pass"] is None
    assert "read result" in json.loads((run/trial["result"]).read_text())["first_error"]


def exercise(work, endpoint, env):
    bucket = endpoint + "/pool"

    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    def cli(*args, check=True):
        return subprocess.run([CLI, *args], env=env, text=True, capture_output=True,
                              check=check, timeout=30)

    def keys(prefix):
        page = ElementTree.fromstring(s3(f"{bucket}?list-type=2&prefix={prefix}"))
        assert page.findtext("{*}IsTruncated") != "true"
        return {key.text for key in page.findall("./{*}Contents/{*}Key")}

    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "keep", bucket + "/sentinel")
    run = Path(cli("bench", "put", "--bucket", "pool", "--endpoint", endpoint, "--objects", "32",
                   "--size", "4096", "--seed", "7", "--output", work/"runs").stdout.splitlines()[0])
    prefix = f"s3anvil/{run.name}/writes/"
    for args in (["--live-keys", "31"], ["--live-keys", "32", "--mix", "put=1"],
                 ["--live-keys", "64", "--mix", "delete=1"],
                 ["--live-keys", "64", "--read-scope", "0-2"], ["--mix", "delete=1"]):
        rejected = cli("bench", "mixed", run, "--requests", "100", *args, check=False)
        assert rejected.returncode and not keys(prefix), rejected

    def phase(workers, shards):
        command = ["distributed", "mixed", run, "--agent", "local", "--agent", "local"] if shards == 2 else [
            "bench", "mixed", run]
        result = json.loads(cli(*command, "--live-keys", "128", "--requests", "200", "--trace",
                                "--mix", "put=2,get=5,stat=1,delete=2", "--concurrency", str(workers)).stdout)
        assert result["successful"] == 200 and result["bytes"] == 140 * 4096, result
        assert {k: v["successful"] for k, v in result["by_op"].items()} == {
            "get": 100, "put": 40, "stat": 20, "delete": 40}
        rows = []
        for path in run.glob(f"trace-{result['trace_id']}-*.tsv.zst"):
            text = subprocess.check_output(["zstdcat", path], text=True)
            rows.extend(csv.DictReader(text.splitlines(), delimiter="\t"))
        assert sorted(int(row["index"]) for row in rows) == list(range(200))
        phases = {row["pool_phase"] for row in rows}
        assert len(phases) == shards
        for phase in phases:
            operations = [row for row in rows if row["pool_phase"] == phase]
            shard = int(operations[0]["index"]) % shards
            expected = set(range(shard, 32, shards))
            removed = set()
            for row in operations:
                index = int(row["index"])
                key = int(row["key_index"])
                assert row["status"] == "ok" and index % shards == key % shards == shard
                if row["op"] == "Put":
                    assert key == 32 + index and key not in expected
                    expected.add(key)
                if row["op"] == "Delete":
                    assert key not in removed
                    removed.add(key)
            assert removed <= expected
            assert all(int(row["key_index"]) in expected for row in operations)
            path = prefix + phase + "/"
            assert keys(path) == {path + f"{key:016x}" for key in expected - removed}
        return [r["key_index"] for r in sorted(rows, key=lambda r: int(r["index"]))]

    assert phase(1, 1) == phase(1, 1)
    phase(4, 1)
    phase(4, 2)
    full = cli("bench", "mixed", run, "--duration", "60", "--concurrency", "1", "--trace",
               "--live-keys", "33", "--mix", "put=1", check=False)
    exhausted = json.loads(full.stdout)
    assert full.returncode and exhausted["successful"] == exhausted["started"] == 1
    assert exhausted["scheduled"] == 2 and exhausted["cancelled"] == 1 and exhausted["failed"] == 0
    assert exhausted["elapsed_s"] < 10 and exhausted["unaccounted"] == 0
    trace = next(run.glob(f"trace-{exhausted['trace_id']}-*.tsv.zst"))
    assert len(subprocess.check_output(["zstdcat", trace]).splitlines()) == 2
    assert "budget exhausted" in exhausted["first_error"]
    timed = json.loads(cli("bench", "get", run, "--rate", "10", "--requests", "5",
                           "--concurrency", "2", "--trace", "--ttfb").stdout)
    assert timed["successful"] > 0
    for trace in run.glob(f"trace-{timed['trace_id']}-*.tsv.zst"):
        rows = subprocess.check_output(["zstdcat", trace], text=True).splitlines()
        for row in csv.DictReader(rows, delimiter="\t"):
            due, sent, end, latency, first = (int(row[name+"_us"]) for name in
                                              ("start", "dispatch", "finish", "latency", "ttfb"))
            assert due == int(row["index"])*100000 and due <= sent <= end
            assert latency <= end-due <= latency+1 and sent-due <= first+1 <= latency+1
    assert cli("bench", "get", run, "--poisson", check=False).returncode
    arrivals = []
    for _ in range(2):
        random = json.loads(cli("distributed", "get", run, "--agent", "local", "--agent", "local",
                                "--rate", "40", "--poisson", "--duration", "1",
                                "--concurrency", "4", "--trace").stdout)
        assert 10 < random["scheduled"] < 75 and random["scheduled"] == random["successful"] + random["missed"]
        offsets = {}
        for trace in run.glob(f"trace-{random['trace_id']}-*.tsv.zst"):
            rows = subprocess.check_output(["zstdcat", trace], text=True).splitlines()
            for row in csv.DictReader(rows, delimiter="\t"):
                offsets[int(row["index"])] = int(row["start_us"])
        assert len(offsets) == random["successful"] and min(offsets.values()) > 0 and max(offsets.values()) < 1000000
        arrivals.append(offsets)
    common = arrivals[0].keys() & arrivals[1].keys()
    assert common and all(arrivals[0][i] == arrivals[1][i] for i in common)
    stopped = interrupt([CLI, "distributed", "mixed", run, "--live-keys", "1000",
                         "--agent", "local", "--agent", "local", "--requests", "1000", "--rate", "16"], env)
    assert stopped["interrupted"] and stopped["unaccounted"] == 0
    agent_faults(work, run, env)
    mutation_faults(work, run, env)
    phase(2, 1)
    cli("test", run)
    cli("clean", run)
    cli("clean", run)
    assert keys("") == {"sentinel"}
    assert s3(bucket + "/sentinel") == b"keep"

    striped = Path(cli("bench", "put", "--bucket", "pool", "--endpoint", endpoint, "--objects", "11",
                       "--prefix-per-worker", "--concurrency", "3", "--output", work/"runs").stdout.splitlines()[0])
    prefix = f"s3anvil/{striped.name}/"
    assert keys(prefix) == {f"{prefix}{i%3:04x}/{i:016x}" for i in range(11)}
    assert json.loads(cli("bench", "list-scan", striped, "--list-page-size", "2").stdout)["successful"] == 1
    assert json.loads(cli("test", striped, "--concurrency", "2").stdout)["successful"] == 11
    mixed = cli("bench", "mixed", striped, "--live-keys", "25", "--requests", "50", "--concurrency", "2")
    assert json.loads(mixed.stdout)["successful"] == 50
    cli("clean", striped)
    assert keys("") == {"sentinel"}

    scenario = work/"pool.json"
    scenario.write_text(json.dumps({
        "version": 1, "dataset": {"bucket": "pool", "endpoint": endpoint, "objects": 16,
                                     "size": 512, "seed": 1, "concurrency": 2, "virtual_host": False,
                                     "output": str(work/"runs")},
        "phases": ["put", {"op": "mixed", "load": {"requests": 100, "live_keys": 40}}],
        "cleanup": True}))
    preview = json.loads(cli("run", scenario, "--preview").stdout)
    assert preview["bounds"]["requests"] == 132 and keys("") == {"sentinel"}
    result = cli("run", scenario, "--max-requests", "132")
    assert '"successful":100' in result.stdout and keys("") == {"sentinel"}, result

    spec = json.loads(scenario.read_text())
    spec["phases"][-1] = dict(op="get", agents=["local", "local"], load=dict(duration_s=30, rate=8))
    scenario.write_text(json.dumps(spec))
    expired = cli("run", scenario, "--max-duration", "1", check=False)
    assert expired.returncode and "--max-duration 1" in expired.stderr, expired
    assert keys("") == {"sentinel"}


if __name__ == "__main__":
    with_objelith(exercise)
    print("Live mixed inventory, interruption, recovery and cleanup passed")
