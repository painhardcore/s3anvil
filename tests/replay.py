from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Event, Thread
from pathlib import Path
import signal
import subprocess
import time

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    bucket = endpoint+"/replay"
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    def cli(*args, error=None):
        result = subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=10)
        if error:
            assert result.returncode and error in result.stderr, result
        else:
            assert not result.returncode, result
        assert "private" not in result.stdout, result
        return result.stdout.splitlines()

    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "keep", bucket+"/private/sentinel")
    target = Path(cli("bench", "put", "--bucket", "replay", "--endpoint", endpoint, "--size", "64",
                      "--objects", "3", "--output", work/"runs")[0])
    before = s3(bucket)
    measured = json.loads(cli("bench", "range", target, "--byte-range", "4-9", "--trace", "--concurrency", "1")[0])
    trace, = target.glob(f"trace-{measured['trace_id']}-*.tsv.zst")
    args = ("replay", "--target", target)
    assert json.loads(cli(*args, trace, "--preview")[0])["bytes_including_seed"] == 210
    cli(*args, trace, "--max-bytes", "209", error="including seeds")
    cli(*args, trace, "--max-requests", "2", error="max-requests")
    assert list(target.parent.iterdir()) == [target]
    path, summary = cli(*args, trace)
    assert json.loads(summary)["result"]["successful"] == 3
    assert {e["offset"] for worker in json.loads((Path(path)/"replay/events.json").read_text()) for e in worker} == {4}
    source = Path(cli("bench", "put", "--bucket", "replay", "--endpoint", endpoint, "--size", "64",
                      "--objects", "5", "--output", work/"runs")[0])
    deleted = json.loads(cli("bench", "delete", source, "--delete-batch-size", "2", "--trace")[0])
    batches = list(source.glob(f"trace-{deleted['trace_id']}-*.tsv.zst"))
    assert deleted["successful"] == 3
    cli(*args, *batches, "--max-objects", "4", error="max-objects")
    cli(*args, *batches, "--max-bytes", "319", error="including seeds")
    cli(*args, *batches, *batches, error="duplicate key")
    path, summary = cli(*args, *batches, "--max-objects", "5", "--max-bytes", "320")
    report = json.loads(summary)
    assert report["cleaned"] and report["objects"] == report["seed_objects"] == 5
    assert report["result"]["successful"] == 3 and report["operations"] == {"delete": 3}
    events = json.loads((Path(path)/"replay/events.json").read_text())
    assert sorted(e["delete_count"] for worker in events for e in worker) == [1, 2, 2]
    assert s3(bucket) == before
    cli("clean", source)
    warp = work/"warp.tsv"

    def write(*events):
        warp.write_text("idx\tfile\top\tn_objects\tbytes\terror\tstart\tend\tduration_ns\n" + "".join(
            f"{i}\tprivate/{key}\t{op}\t1\t{size}\t\t2026-01-01T00:00:{sec:02}Z\t2026-01-01T00:00:{sec:02}.001Z\t1000000\n"
            for i, (sec, key, op, size) in enumerate(events)))

    write((0, "missing", "GET", 0))
    warp.write_text(warp.read_text().replace("\t0\t\t2026", "\t0\tprivate-error\t2026"))
    cli(*args, warp, error="--failure-status")
    path, summary = cli(*args, warp, "--failure-status", "404")
    assert json.loads(summary)["expected_failures"] == 1
    assert "private-error" not in (Path(path)/"replay/events.json").read_text()
    native = work/"failed.tsv"
    native.write_text("index\tkey_index\top\tstart_us\tlatency_us\tbytes\tstatus\tendpoint\n"
                      "0\t0\tdelete\t0\t1000\t0\tok\tlocal\n1\t0\tstat\t1000\t50\t0\terror\tlocal\n")
    path, summary = cli(*args, native, "--failure-status", "404")
    assert json.loads(summary)["result"]["successful"] == 2
    path, _ = cli(*args, native, "--failure-status", "403", error="expected HTTP 403")
    detail = json.loads((Path(path)/"replay/failure.json").read_text())
    assert detail["failure"]["http_status"] == 404 and detail["expected"]["http_status"] == 403
    native.write_text(native.read_text().replace("\tstat\t", "\tput\t"))
    cli(*args, native, "--failure-status", "404", error="failed mutations")
    assert s3(bucket) == before

    write((2, "sentinel", "GET", 64), (1, "sentinel", "DELETE", 0))
    cli(*args, warp, error="after removal")
    write((1, "a", "PUT", 65))
    cli(*args, warp, error="length differs")
    write((1, "a", "PUT", 64), (2, "a", "GET", 64), (4, "a", "PUT", 64),
          (3, "a", "DELETE", 0), (5, "a", "STAT", 0), (1, "sentinel", "GET", 64))
    path, summary = cli(*args, warp, "--speed", "100")
    report = json.loads(summary)
    assert report["seed_objects"] == 1 and report["objects"] == 2 and report["bytes_including_seed"] == 320
    assert report["cleaned"] and report["result"]["successful"] == 6 and report["last_arrival_s"] == 0.04
    assert "private" not in (Path(path)/"replay/events.json").read_text()
    calls = []
    seen = set()
    threshold = 1
    trigger = Event()
    overlap = False

    class Broken(BaseHTTPRequestHandler):
        def reply(self, body):
            self.send_response(200)
            self.send_header("x-amz-request-id", f"case-{len(calls)}")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            seen.add(self.path.split("?")[0])
            if self.path.split("?")[0].endswith("0000000000000001"):
                trigger.set()
            calls.append("put")
            self.reply(b"")

        def do_GET(self):
            if "uploads" in self.path:
                self.reply(b"<ListMultipartUploadsResult/>")
            elif "versions" in self.path:
                seen.clear()
                trigger.clear()
                self.reply(b"<ListVersionsResult/>")
            else:
                calls.append("get")
                if overlap:
                    trigger.wait(0.6)
                corrupt = trigger.is_set() if threshold is None else len(seen) >= threshold
                self.reply(bytes([int(corrupt)])*64)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Broken) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        broken = work/"broken"
        broken.mkdir()
        manifest = json.loads((target/"manifest.json").read_text())
        manifest["zero_payload"] = True
        manifest["endpoint"] = f"http://127.0.0.1:{server.server_port}"
        (broken/"manifest.json").write_text(json.dumps(manifest))
        write((0, "a", "PUT", 64), (0, "a", "PUT", 64), (0, "a", "GET", 64))
        for cap in (320, 319):
            calls.clear()
            path, summary = cli("replay", warp, "--target", broken, "--minimize", "--max-bytes", str(cap),
                                error="data mismatch")
            assert json.loads(summary)["cleaned"]
            detail = json.loads((Path(path)/"replay/failure.json").read_text())
            assert "private" not in json.dumps(detail) and detail["seed"] == manifest["seed"]
            assert detail["failure"]["request_id"] == "case-3" and detail["failure"]["http_status"] == 200
            assert detail["expected"]["bytes"] == 64 and detail["failure"]["worker"] == 0
            if cap == 320:
                proof = detail["isolation"]
                assert proof["reproduced"] and proof["seed_keys"] == [0] and proof["workers"][0][0]["start"] == 0
                assert proof["failure"]["request_id"] == "case-5"
                assert calls == ["put", "put", "get", "put", "get"]
            else:
                assert "budget" in detail["isolation_skipped"] and calls == ["put", "put", "get"]
        threshold = 2
        write((0, "a", "PUT", 64), (1, "b", "PUT", 64), (2, "a", "GET", 64))
        for window in (1, 2):
            calls.clear()
            path, summary = cli("replay", warp, "--target", broken, "--minimize", "--minimize-window", str(window),
                                "--speed", "10", error="data mismatch")
            proof = json.loads((Path(path)/"replay/failure.json").read_text())["isolation"]
            assert proof["event_count"] == window and proof["reproduced"] == (window == 2), proof
            assert json.loads(summary)["cleaned"] and not seen
            if window == 2:
                left, right = proof["workers"]
                assert left[0]["op"] == "get" and right[0]["op"] == "put" and proof["seed_keys"] == [0]
                assert left[0]["start"] - right[0]["start"] == 100_000_000
                assert proof["total_bytes_with_retries"] == 512
        threshold = None
        write((0, "a", "PUT", 64), (1, "b", "PUT", 64), (2, "c", "PUT", 64), (3, "a", "GET", 64))
        path, _ = cli("replay", warp, "--target", broken, "--minimize", "--speed", "10", error="data mismatch")
        proof = json.loads((Path(path)/"replay/failure.json").read_text())["isolation"]
        assert proof["reproduced"] and sorted(e["ordinal"] for w in proof["workers"] for e in w) == [1, 3], proof
        overlap = True
        write((0, "a", "GET", 64), (1, "b", "PUT", 64))
        path, _ = cli("replay", warp, "--target", broken, "--minimize", "--speed", "10", error="data mismatch")
        proof = json.loads((Path(path)/"replay/failure.json").read_text())["isolation"]
        assert proof["reproduced"] and proof["event_count"] == 2, proof
        assert proof["failure"]["last_started"] == 1 and proof["failure"]["event"]["ordinal"] == 0
        assert not seen
        server.shutdown()
    write((0, "a", "PUT", 64), (50, "a", "GET", 64))
    with subprocess.Popen([CLI, *args, warp], env=env, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as process:
        path = Path(process.stdout.readline().strip())
        deadline = time.monotonic() + 5
        while path.name.encode() not in s3(bucket):
            assert time.monotonic() < deadline
            time.sleep(.02)
        process.send_signal(signal.SIGINT)
        out, err = process.communicate(timeout=5)
        assert process.returncode and json.loads(out)["cleaned"], (out, err)
    assert s3(bucket) == before and s3(bucket+"/private/sentinel") == b"keep"
    cli("clean", target)


if __name__ == "__main__":
    with_objelith(exercise)
