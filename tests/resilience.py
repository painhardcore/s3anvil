import csv
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Barrier, Thread
from pathlib import Path
import subprocess
from xml.etree import ElementTree
from silo import with_silo
from signing import verify_signatures, verify_server

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    def cli(*args, fail=False):
        result = subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=30)
        assert bool(result.returncode) == fail, result
        return result.stdout.splitlines()

    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    bucket = endpoint+"/resilient"
    s3("-X", "PUT", bucket)
    base = ["--endpoint", endpoint, "--objects", "6", "--size", "512", "--output", work/"runs"]
    run = Path(cli("bench", "put", *base, "--bucket", "resilient")[0])
    before = s3(bucket)
    custom = Path(cli("bench", "put", *base, "--bucket", "resilient", "--concurrency", "2",
                      "--prefix-per-worker", "--key-width", "4", "--key-template", "log/day-{index}.dat")[0])
    prefix = f"s3anvil/{custom.name}/"
    names = [f"{i%2:04x}/log/day-{i:04}.dat" for i in range(6)]
    listing = s3(bucket)
    assert all((prefix+name).encode() in listing for name in names)
    cli("bench", "list-scan", custom, "--list-page-size", "2")
    cli("test", custom)
    tree = work/"tree"
    discover = ["discover", "--tree", tree, "--endpoint", endpoint, "--bucket", "resilient",
                "--prefix", prefix, "--output", work/"runs"]
    tree.write_text("d 0000/log\n" + "".join(f"f 512 {name}\n" for name in names))
    imported = Path(cli(*discover)[0])
    cli("bench", "get", imported, "--size-only")
    cli("bench", "delete", imported, fail=True)
    cli(*discover, "--limit", "3", fail=True)
    for invalid in ["f 1 ../bad", "f 0 duplicate\nf 0 duplicate", "f -1 bad"]:
        tree.write_text(invalid)
        cli(*discover, fail=True)
    for pattern in ["../{index}", "fixed", "{index}/{index}"]:
        cli("bench", "put", *base, "--bucket", "resilient", "--key-template", pattern, fail=True)
    cli("clean", custom)
    assert s3(bucket) == before
    for fault in ("reset", "throttle"):
        result = json.loads(cli("distributed", "get", run, "--agent", "local", "--agent", "local",
                                "--fault", fault, "--fault-every", "3", "--fault-attempts", "2",
                                "--read-retries", "2", "--retry-delay-ms", "1", "--trace")[0])
        assert result["successful"] == 6 and result["injected"] == result["retried"] == 4, result
        rows = {}
        for file in run.glob(f"trace-{result['trace_id']}-*.tsv.zst"):
            data = subprocess.check_output(["zstd", "-qdc", file], text=True)
            rows.update({int(row["index"]): int(row["injected_attempts"]) for row in
                         csv.DictReader(data.splitlines(), delimiter="\t")})
        assert rows == {i: 2 if i%3 == 0 else 0 for i in range(6)}, rows
    for fault, error in (("timeout", "timed out"), ("corrupt", "mismatch"), ("throttle", "503"), ("reset", "reset")):
        result = json.loads(cli("bench", "range", run, "--fault", fault, "--fault-every", "2",
                                "--request-timeout-ms", "250", fail=True)[0])
        assert result["injected"] == result["failed"] == result["successful"] == 3, result
        assert error in result["first_error"], result
    cli("bench", "get", run, "--fault", "corrupt", "--size-only", fail=True)
    cli("bench", "get", run, "--fault", "timeout", fail=True)
    cli("bench", "delete", run, "--fault", "reset", fail=True)
    assert s3(bucket) == before
    assert json.loads(cli("test", run)[0])["successful"] == 6
    split = json.loads(cli("distributed", "get", run, "--agent", "local", "--agent", "local",
                           "--concurrency", "2", "--range-concurrency", "3", "--ttfb", "--bandwidth", "12288")[0])
    assert split["successful"] == split["ttfb"]["samples"] == 6 and split["bytes"] == 3072, split
    assert split["elapsed_s"] >= 0.245
    capped = json.loads(cli("bench", "range", run, "--byte-range", "10-41", "--concurrency", "1",
                           "--agent-bandwidth", "4096", "--worker-bandwidth", "1024")[0])
    assert capped["elapsed_s"] >= 0.18 and capped["bytes"] == 192
    capped = json.loads(cli("distributed", "get", run, "--agent", "local", "--agent", "local",
                            "--concurrency", "2", "--agent-bandwidth", "6144")[0])
    assert capped["elapsed_s"] >= 0.245 and capped["bytes"] == 3072
    cli("bench", "range", run, "--range-concurrency", "3", fail=True)
    cli("bench", "get", run, "--bandwidth", "0", fail=True)
    cli("bench", "get", run, "--rate", "1", "--bandwidth", "4096", fail=True)
    payload = s3(bucket+f"/s3anvil/{run.name}/0000000000000000")
    verify_signatures(work, run, env, cli, payload)
    verify_server(work, endpoint, env, "resilient")
    key = "legacy/object-7"
    block = (key * 4096)[:4096]
    legacy = block * 17 + block[:23]
    s3("-X", "PUT", "--data-binary", legacy, bucket+"/"+key)
    corpus = Path(cli("discover", "--endpoint", endpoint, "--bucket", "resilient",
                      "--prefix", "legacy/", "--output", work/"runs")[0])
    verify = "--s3tester-legacy"
    cli("test", corpus, verify)
    cli("distributed", "get", corpus, verify, "--agent", "local", "--range-concurrency", "3")
    for flags in ([], ["--sdk"]):
        result = json.loads(cli("bench", "range", corpus, verify, "--byte-range", "4091-4110", *flags)[0])
        assert result["successful"] == 1 and result["bytes"] == 20, result
    cli("bench", "get", run, verify, fail=True)
    cli("bench", "stat", corpus, verify, fail=True)
    cli("bench", "get", corpus, verify, "--size-only", fail=True)
    corrupt = legacy[:4096] + "!" + legacy[4097:]
    s3("-X", "PUT", "--data-binary", corrupt, bucket+"/"+key)
    result = json.loads(cli("bench", "range", corpus, verify, "--byte-range", "4091-4110", fail=True)[0])
    assert result["failed"] == 1 and "data mismatch" in result["first_error"], result
    cli("test", corpus, verify, "--sdk", fail=True)
    cli("bench", "get", corpus, "--size-only")
    s3("-X", "DELETE", bucket+"/"+key)
    assert s3(bucket) == before
    selected = []
    barrier = Barrier(3)

    class Slices(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            start, end = map(int, self.headers["Range"][6:].split("-"))
            selected.append((start, end))
            barrier.wait(timeout=5)
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/512")
            self.send_header("Content-Length", str(end-start+1))
            self.end_headers()
            self.wfile.write(payload[start:end+1])

    with ThreadingHTTPServer(("127.0.0.1", 0), Slices) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        sliced = work/"sliced"
        sliced.mkdir()
        dataset = json.loads((run/"manifest.json").read_text())
        dataset.update(endpoint=f"http://127.0.0.1:{server.server_port}", objects=1)
        (sliced/"manifest.json").write_text(json.dumps(dataset))
        result = json.loads(cli("bench", "get", sliced, "--range-concurrency", "3")[0])
        assert result["bytes"] == 512 and sorted(selected) == [(0, 170), (171, 341), (342, 511)]
        result = json.loads(cli("bench", "get", sliced, "--range-concurrency", "3", "--fault", "corrupt", fail=True)[0])
        assert result["failed"] == 1 and result["bytes"] == 0 and result["injected"] == 1
        server.shutdown()
    successful = next(run.glob("Put-*.json"))
    failed = next(path for path in run.glob("Range-*.json") if json.loads(path.read_text())["failed"])
    cli("gate", failed, "--max-failed", "3")
    result = cli("gate", successful, failed, "--junit", work/"gate.xml", fail=True)
    assert [json.loads(row)["status"] for row in result] == ["pass", "fail"]
    gate = ElementTree.parse(work/"gate.xml").getroot()
    assert gate.get("tests") == "2" and gate.get("failures") == "1"
    saved = (work/"gate.xml").read_bytes()
    cli("gate", successful, "--junit", work/"gate.xml", fail=True)
    assert (work/"gate.xml").read_bytes() == saved
    retried = next(path for path in run.glob("distributed-Get-*.json") if json.loads(path.read_text())["retried"])
    cli("gate", retried, "--max-retried", "4")
    cli("gate", retried, "--max-retried", "3", fail=True)
    cli("gate", successful, "--max-p99-us", "0", fail=True)
    cli("gate", successful, "--min-successful", "7", fail=True)
    matrix = json.loads(cli("capabilities", run)[0])["checks"]
    states = {c["case"]: c["status"] for c in matrix}
    assert states["list-v2"] == "supported" and states["versioning"] == "disabled", states
    assert s3(bucket) == before
    cli("capabilities", run, "--require", "versioning", fail=True)
    probe, result = cli("capabilities", run, "--probe", "--require", "byte-ranges", "--junit", work/"caps.xml")
    assert len(json.loads(result)["checks"]) == len(matrix)+15
    assert ElementTree.parse(work/"caps.xml").getroot().get("failures") == "0"
    assert Path(probe) != run and s3(bucket) == before
    options = ["--steps", "60", "--keys", "3", "--seed", "11"]
    example, summary = cli("model", run, *options)
    assert json.loads(summary)["targets"][0]["cleaned"]
    events = (Path(example)/"model"/"steps.json").read_bytes()
    managed = Path(cli("bench", "put", *base, "--managed-buckets", "1")[0])
    disposable = f"{endpoint}/{json.loads((managed/'manifest.json').read_text())['bucket']}"
    cli("bench", "get", managed, "--trace")
    for command in [("model", managed, *options), ("atomic-pool", managed, "--keys", "2", "--rounds", "2"),
                    ("replay", *managed.glob("trace-*.tsv.zst"), "--target", managed),
                    ("shared-upload", managed, "--agent", "local", "--agent", "local",
                     "--size", "10485760", "--part-size", "5242880")]:
        borrowed = cli(*command)[0]
        cli("clean", borrowed)
        cli("test", managed)
    cli("clean", managed)
    assert subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                           "anvil:objelith-secret", disposable], capture_output=True).returncode == 22
    assert {s["action"] for s in json.loads(events)} == {"get", "put", "head", "list", "range", "delete", "copy"}

    def compare(other_work, other, other_env):
        subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                        "s3anvil-test:sample-test-secret", "-X", "PUT", other+"/candidate"], check=True)
        verify_server(other_work, other, other_env, "candidate", query=True)
        candidate = Path(subprocess.check_output([CLI, "bench", "put", "--bucket", "candidate", "--objects", "3",
                         "--endpoint", other, "--output", other_work/"runs"], env=other_env, text=True).splitlines()[0])
        credentials = work/"credentials"
        credentials.write_text("[second]\naws_access_key_id=s3anvil-test\naws_secret_access_key=sample-test-secret\n")
        env["AWS_SHARED_CREDENTIALS_FILE"] = str(credentials)
        a, b, summary = cli("differential", run, candidate, *options, "--candidate-profile", "second",
                            "--junit", work/"diff.xml")
        assert json.loads(summary)["first_difference"] is None
        for path in [a, b]:
            assert (Path(path)/"model"/"steps.json").read_bytes() == events
            responses = json.loads((Path(path)/"model"/"responses.json").read_text())
            assert len(responses) == 60 and any(row["http_status"] == 404 for row in responses)
        with credentials.open("a") as out:
            out.write("[first]\naws_access_key_id=anvil\naws_secret_access_key=objelith-secret\n")
        spec = work/"tenants.json"
        tenants = [dict(name="reader", profile="first", run=str(run.relative_to(work)), op="get",
                        requests=5, concurrency=2, rate=50, max_bytes=2560),
                   dict(name="writer", profile="second", run=str(candidate), op="put", requests=3, concurrency=2)]
        spec.write_text(json.dumps(tenants))
        estimate = json.loads(cli("tenants", spec, "--preview")[0])
        assert estimate["requests"] == 8 and estimate["tenants"][0]["max_bytes"] == 2560
        assert "second" not in str(estimate)
        cli("tenants", spec, "--max-requests", "7", fail=True)
        cli("tenants", spec, "--max-bytes", str(estimate["max_bytes"]-1), fail=True)
        target, output = cli("tenants", spec)
        assert Path(target) != candidate and "secret" not in output
        results = json.loads(output)["tenants"]
        assert [r["successful"] for r in results] == [5, 3] and all(r["passed"] for r in results)
        assert all(Path(r["result"]).exists() for r in results)
        assert subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                         "s3anvil-test:sample-test-secret", other+"/candidate"]).count(b"<Contents>") == 3
        tenants[0]["max_bytes"] = 100
        spec.write_text(json.dumps(tenants))
        cli("tenants", spec, fail=True)
        subprocess.run([CLI, "clean", candidate], env=other_env, check=True)

    class Denied(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def denied(self):
            self.send_error(403)

        do_HEAD = do_PUT = do_DELETE = denied

        def do_GET(self):
            for name, result in [("uploads", "ListMultipartUploadsResult"), ("versions", "ListVersionsResult")]:
                if name in self.path:
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(f"<{result}/>".encode())
                    return
            self.denied()

    with ThreadingHTTPServer(("127.0.0.1", 0), Denied) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        dataset.update(endpoint=f"http://127.0.0.1:{server.server_port}")
        (sliced/"manifest.json").write_text(json.dumps(dataset))
        _, _, mismatch = cli("differential", run, sliced, "--steps", "4", "--junit", work/"mismatch.xml", fail=True)
        mismatch = json.loads(mismatch)
        assert mismatch["first_difference"]["candidate_http"] == 403, mismatch
        assert all(t["cleaned"] for t in mismatch["targets"]), mismatch
        assert ElementTree.parse(work/"mismatch.xml").getroot().get("failures") == "1"
        server.shutdown()

    with_silo(compare)
    assert s3(bucket) == before
    cli("clean", run)


if __name__ == "__main__":
    with_objelith(exercise)
