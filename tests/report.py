import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
from threading import Event, Thread
import time
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                    "--user", "anvil:objelith-secret", "-X", "PUT", endpoint+"/reports"], check=True)

    def cli(*args):
        return subprocess.check_output([CLI, *args], env=dict(env, INFLUX_TOKEN="local-report-token"), text=True)

    trace = work/"warp-timing.csv"
    base = "2026-01-01T00:00:00"
    trace.write_text(
        "op\tn_objects\tbytes\terror\tstart\tfirst_byte\tlast_byte\tend\tduration_ns\n"
        f"GET\t1\t8\t\t{base}Z\t{base}.000000200Z\t\t{base}.000001000Z\t1000\n"
        f"PUT\t1\t8\t\t{base}Z\t\t{base}.000000700Z\t{base}.000001000Z\t1000\n"
        f"GET\t1\t0\tfailed\t{base}Z\t\t\t{base}.000001000Z\t1000\n"
    )
    trace.write_text(trace.read_text()+f"DELETE\t1\t0\tAccessDenied Bearer private\t{base}Z\t\t\t{base}.000001000Z\t1000\n")
    imported = {row["op"]: row for row in map(json.loads, cli("import-warp", trace).splitlines())}
    assert imported["DELETE"]["error_counts"] == {"authorization": 1} and "private" not in str(imported)
    assert imported["GET"]["error_counts"] == {"other": 1}
    assert imported["DELETE"]["p99_ns"] is None and imported["DELETE"]["p95_ns"] is None
    assert imported["GET"]["failed"] == 1 and imported["GET"]["ttfb"] == {"samples": 1, "p95_ns": 200, "p99_ns": 200}
    assert imported["PUT"]["ttfb"] == {"samples": 1, "p95_ns": 300, "p99_ns": 300}
    trace.write_text("op\tn_objects\tbytes\terror\tstart\tend\tduration_ns\n"
                     f"GET\t1\t8\t\t{base}Z\t{base}.000001000Z\t1000\n")
    assert "ttfb" not in json.loads(cli("import-warp", trace))

    captures = []
    for client in ("a", "b"):
        group = {"clients": [client], "start_time": base+"Z", "end_time": base+".001Z",
                 "total_requests": 1, "total_errors": 1, "first_errors": ["Authorization: Bearer private"]}
        capture = {"v": 2, "final": True, "commandline": "warp --secret-key=private",
                   "total": group, "by_op_type": {"GET": group}}
        captures.append(work/f"warp-{client}.json")
        captures[-1].write_text(json.dumps(capture))
    output = work/"merged-warp.json"
    cli("merge-warp", "--output", output, *captures)
    assert "private" not in output.read_text()
    assert json.loads(output.read_text())["by_op_type"]["GET"]["total_errors"] == 2
    group["requests_by_client"] = {"b": [{"error": "https://host/file?X-Amz-Signature=private"}]}
    captures[-1].write_text(json.dumps(capture))
    refused = work/"refused.json"
    rejected = subprocess.run([CLI, "merge-warp", "--output", refused, *captures], env=env, text=True,
                              capture_output=True, timeout=10)
    assert rejected.returncode and "sensitive" in rejected.stderr and "private" not in rejected.stderr
    assert not refused.exists()
    original = captures[0].read_text()
    marker = "https://example.invalid/?X-Amz-Signature=private"
    for label in ["warp_version", "warp_commit", "warp_date", "Title", "hosts", "clients",
                  "by_client", "by_host", "by_op_type", "by_obj_log_2_size"]:
        sample = json.loads(original)
        if label.startswith("by_"):
            sample[label] = {marker: sample["total"]}
        elif label.startswith("warp_"):
            sample[label] = marker
        elif label == "Title":
            sample["total"][label] = marker
        else:
            sample["total"][label] = [marker]
        captures[0].write_text(json.dumps(sample))
        second = json.loads(original)
        second["total"]["clients"] = ["b"]
        captures[1].write_text(json.dumps(second))
        result = subprocess.run([CLI, "merge-warp", "--output", refused, *captures], env=env, text=True,
                                capture_output=True, timeout=10)
        assert result.returncode and "sensitive" in result.stderr and "private" not in result.stderr, (label, result)
        assert not refused.exists()
    run = Path(cli("bench", "put", "--endpoint", endpoint, "--bucket", "reports",
                   "--objects", "3", "--output", work/"runs").splitlines()[0])
    report = next(run.glob("Put-*.json"))
    expected = json.loads(cli("analyze", report))
    for field in ["dataset", "trace_id", "tool_version", "workload_fingerprint", "endpoints"]:
        modified = json.loads(report.read_text())
        marker = "https://example.invalid/path?X-Amz-Signature=private"
        modified[field] = {marker: dict(successful=3, failed=0, bytes=12288)} if field == "endpoints" else marker
        unsafe = work/"sensitive.json"
        unsafe.write_text(json.dumps(modified))
        junit = work/f"{field}.xml"
        for command in [("analyze",), ("export-influx",), ("merge", unsafe), ("compare", unsafe),
                        ("gate", "--junit", junit)]:
            check = subprocess.run([CLI, *command, unsafe], text=True, capture_output=True, timeout=5, env=env)
            assert check.returncode and "private" not in check.stdout+check.stderr, check
        assert "private" not in junit.read_text()
    failed = json.loads(report.read_text())
    failed.update(successful=0, failed=3, bytes=0, latency_us=[], first_error="Bearer hidden-token")
    failed.pop("endpoints", None)
    failed_path = work/"failed.json"
    failed_path.write_text(json.dumps(failed))
    summary = json.loads(cli("analyze", failed_path))
    assert all(summary[name] is None for name in ("p50_us", "p95_us", "p99_us"))
    assert "hidden-token" not in str(summary)
    exported = cli("export-influx", failed_path)
    assert "p99_us=" not in exported and "null" not in exported and "failed=3u" in exported
    zero = Path(cli("bench", "put", "--endpoint", endpoint, "--bucket", "reports", "--objects", "3",
                    "--zero-payload", "--output", work/"runs").splitlines()[0])
    different = subprocess.run([CLI, "compare", report, next(zero.glob("Put-*.json"))], env=env,
                               text=True, capture_output=True, timeout=5)
    assert different.returncode and "different workload settings" in different.stderr, different
    cli("clean", zero)
    previous = json.loads(report.read_text())
    previous.pop("workload_fingerprint")
    legacy = work/"legacy-report.json"
    legacy.write_text(json.dumps(previous))
    assert not json.loads(cli("compare", legacy, report))["workload_settings_checked"]
    with subprocess.Popen([CLI, "serve", run, "--listen", "127.0.0.1:0"],
                          env=env, stdout=subprocess.PIPE, text=True) as server:
        try:
            url = server.stdout.readline().strip()
            with urlopen(url, timeout=5) as response:
                assert "s3anvil reports" in response.read().decode()
            with urlopen(url+"/results.json", timeout=5) as response:
                rows = json.load(response)
            assert len(rows) == 1 and rows[0]["summary"] == expected, rows
            cli("test", run)
            (run/"corrupt.json").write_text("{")
            (run/"password=private.json").write_text(unsafe.read_text())
            with urlopen(url+"/results.json", timeout=5) as response:
                rows = json.load(response)
            assert {row["summary"]["op"] for row in rows if row["summary"]} == {"put", "get"}, rows
            assert len(rows) == 4 and len([r for r in rows if r["error"]]) == 2, rows
            assert "private" not in json.dumps(rows)
            with urlopen(url+"/metrics", timeout=5) as response:
                assert "version=0.0.4" in response.headers["Content-Type"]
                text = response.read().decode()
            assert "s3anvil_invalid_reports 2" in text and run.name not in text, text
            for op in ("put", "get"):
                assert f's3anvil_successful{{phase="Measured",op="{op}"}} 3' in text, text
                assert f's3anvil_bytes{{phase="Measured",op="{op}"}} 12288' in text, text
        finally:
            server.terminate()
            assert server.wait(timeout=5) == 0

    received = []
    interval_received = Event()

    class InfluxEndpoint(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            received.append((urlsplit(self.path), self.headers["Authorization"], data))
            if data.startswith(b"s3anvil_interval,"):
                interval_received.set()
            if "slow" in self.path:
                time.sleep(0.5)
            self.send_response(503 if "reject" in self.path else 204)
            self.end_headers()

    point = cli("export-influx", report)
    assert point.startswith(f"s3anvil,dataset={run.name},op=put "), point
    assert "successful=3u" in point and "failed=0u" in point, point
    with ThreadingHTTPServer(("127.0.0.1", 0), InfluxEndpoint) as sink:
        worker = Thread(target=sink.serve_forever)
        worker.start()
        try:
            destination = f"http://127.0.0.1:{sink.server_port}"
            cli("export-influx", report, "--endpoint", destination,
                "--org", "local org", "--bucket", "local report")
            live_env = dict(env, INFLUX_TOKEN="local-report-token", INFLUX_ENDPOINT=destination,
                            INFLUX_ORG="local org", INFLUX_BUCKET="local report")
            with subprocess.Popen([CLI, "bench", "get", run, "--influx", "--duration", "3",
                                   "--rate", "16", "--concurrency", "2"], env=live_env,
                                  text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as phase:
                try:
                    assert interval_received.wait(2.5) and phase.poll() is None
                    stdout, stderr = phase.communicate(timeout=10)
                    assert phase.returncode == 0, stderr
                finally:
                    if phase.poll() is None:
                        phase.kill()
            result = json.loads(stdout)
            samples = received[1:]
            assert len(samples) >= 2, samples
            assert all(data.startswith(f"s3anvil_interval,dataset={run.name},op=get,".encode())
                       for _, _, data in samples), samples
            fields = [dict(pair.split("=") for pair in data.decode().split()[1].split(","))
                      for _, _, data in samples]
            for name in ("successful", "failed", "bytes"):
                assert sum(int(sample[name].rstrip("u")) for sample in fields) == result[name], fields

            offset = len(received)
            started = time.monotonic()
            agents = subprocess.run([CLI, "distributed", "get", run, "--influx", "--agent", "local",
                                     "--agent", "local", "--requests", "6"],
                                    env=dict(live_env, INFLUX_BUCKET="slow"), text=True,
                                    capture_output=True, check=True, timeout=15)
            summary = json.loads(agents.stdout)
            assert summary["successful"] == 6, summary
            assert time.monotonic() - started - summary["elapsed_s"] >= 0.45, summary
            assert {data.decode().split()[0].rsplit("=", 1)[-1] for _, _, data in received[offset:]} == {"0", "1"}

            rejected = subprocess.run([CLI, "bench", "get", run, "--influx"], text=True,
                                      capture_output=True, check=True, timeout=10,
                                      env=dict(live_env, INFLUX_BUCKET="reject"))
            assert json.loads(rejected.stdout)["successful"] == 3 and "dropped 1 samples" in rejected.stderr
        finally:
            sink.shutdown()
            worker.join()
    request, token, body = received[0]
    assert request.path == "/api/v2/write", request
    assert parse_qs(request.query) == {"org": ["local org"], "bucket": ["local report"], "precision": ["ns"]}
    assert token == "Token local-report-token" and body.decode() == point, received
    for mode, agents in (("bench", []), ("distributed", ["--agent", "local"] * 2)):
        mixed = json.loads(cli(mode, "mixed", run, "--requests", "100", "--concurrency", "4", *agents))
        assert {k: v["successful"] for k, v in mixed["by_op"].items()} == {"get": 90, "put": 10}
        path = next(run.glob(("distributed-" if agents else "") + "Mixed-*.json"))
        raw = json.loads(path.read_text())
        assert json.loads(cli("analyze", path)) == mixed
        compared = json.loads(cli("compare", path, path))["by_op"]
        assert {k: v["baseline_samples"] for k, v in compared.items()} == {"get": 90, "put": 10}
        assert all(compared[k]["candidate_p99_us"] == v["p99_us"] for k, v in mixed["by_op"].items())
        merged = work/"merged.json"
        merged.write_text(cli("merge", path, path))
        combined = json.loads(cli("analyze", merged))
        for op, stats in mixed["by_op"].items():
            assert combined["by_op"][op] == dict(stats, successful=stats["successful"] * 2)
        old = work/"old-mixed.json"
        legacy = raw.copy()
        del legacy["operation_latency_us"]
        old.write_text(json.dumps(legacy))
        assert "by_op" not in json.loads(cli("analyze", old))
        assert "operation_latency_us" not in json.loads(cli("merge", old, path))
        raw["operation_latency_us"]["get"][0][1] += 1
        broken = work/"broken.json"
        broken.write_text(json.dumps(raw))
        for args in (["analyze", broken], ["compare", path, broken], ["merge", path, broken]):
            rejected = subprocess.run([CLI, *args], env=env, capture_output=True, text=True)
            assert rejected.returncode and "operation" in rejected.stderr, rejected
    for op, mode, agents in (("list-scan", "bench", []), ("list", "distributed", ["--agent", "local"] * 2)):
        listing = json.loads(cli(mode, op, run, "--requests", "4", "--first-object", "--trace",
                                 "--list-page-size", "1", "--concurrency", "2", *agents))
        assert listing["first_object"]["samples"] == 4 and "ttfb" not in listing
        path = next(run.glob("distributed-List-*.json" if agents else "ListScan-*.json"))
        assert "first_byte_us" not in json.loads(path.read_text())
        merged = json.loads(cli("merge", path, path))
        assert sum(count for _, count in merged["first_object_us"]) == 8
        comparison = json.loads(cli("compare", path, path))
        assert comparison["first_object"]["p99_ratio"] == 1
        traces = list(run.glob(f"trace-{listing['trace_id']}-*.tsv.zst"))
        assert traces
        for trace in traces:
            lines = subprocess.check_output(["zstdcat", trace], text=True).splitlines()
            assert lines[0].endswith("first_object_us")
            assert all(row.split("\t")[-1].isdigit() for row in lines[1:])
    with subprocess.Popen([CLI, "--prometheus-listen", "127.0.0.1:0", "bench", "get", run,
                           "--rate", "1", "--duration", "2"], env=env, text=True,
                          stderr=subprocess.PIPE, stdout=subprocess.PIPE) as client:
        url = client.stderr.readline().strip()
        assert url.startswith("http://127.0.0.1:") and url.endswith("/metrics"), url
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with urlopen(url, timeout=1) as response:
                metrics = response.read().decode()
            if 's3anvil_successful{phase="Live",op="get"} 2' in metrics:
                break
            time.sleep(0.05)
        else:
            raise AssertionError(metrics)
        out, err = client.communicate(timeout=4)
        assert client.returncode == 0, err
        summary = json.loads(out)
        for field in ("successful", "failed", "bytes"):
            assert f's3anvil_{field}{{phase="Live",op="get"}} {summary[field]}' in metrics, metrics
    cli("clean", run)


if __name__ == "__main__":
    with_objelith(exercise)
    print("Report HTTP server and InfluxDB export and streaming contracts passed")
