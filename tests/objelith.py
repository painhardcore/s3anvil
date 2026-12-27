from contextlib import ExitStack
import base64
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time
from urllib.request import urlopen
from urllib.parse import parse_qs, quote, unquote, urlsplit
from xml.etree import ElementTree
import zlib

ROOT = Path(__file__).resolve().parents[1]
SERVER = Path(os.environ.get("OBJELITH_BIN", ROOT.parent / "objelith/target/release/objelith")).resolve()
CLI = Path(os.environ.get("S3ANVIL_BIN", ROOT / "target/debug/s3anvil")).resolve()
EXTENDED_CASES = {"byte-ranges", "conditional-read", "conditional-copy", "conditional-delete",
                  "checksum-rejection", "self-copy", "delimiter-pagination", "multipart-validation", "multipart-abort",
                  "tag-removal", "legal-hold"}


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def exercise(work, endpoint, env):
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    def cli(*args, check=True, environ=env):
        return subprocess.run([CLI, *args], env=environ, text=True, capture_output=True, check=check)

    for name in ["ordinary", "versioned"]:
        bucket = f"{endpoint}/{name}"
        s3("-X", "PUT", bucket)
        if name == "versioned":
            s3("-X", "PUT", "-d", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>", bucket+"?versioning")
        s3("-X", "PUT", "-d", "keep", bucket+"/sentinel")
        observer = endpoint.replace("127.0.0.1", "localhost")
        run = Path(cli("bench", "put", "--bucket", name, "--endpoint", endpoint,
                       "--observe-endpoint", observer, "--objects", "9",
                       "--output", str(work/"runs")).stdout.splitlines()[0])
        scan = json.loads(cli("bench", "list-scan", run, "--list-page-size", "2").stdout)
        assert scan["successful"] == scan["scheduled"] == 1, scan
        if name == "ordinary":
            extra = f"{bucket}/s3anvil/{run.name}/ffffffffffffffff"
            s3("-X", "PUT", "-d", "extra", extra)
            rejected = cli("bench", "list-scan", run, "--list-page-size", "2", check=False)
            output = json.loads(rejected.stdout)
            assert rejected.returncode and output["failed"] == 1 and "ffffffffffffffff" in output["first_error"], output
            s3("-X", "DELETE", extra)
        for operation in ["get", "stat", "range", "copy", "list", "mixed", "atomic", "tagging",
                          "acl-put", "acl-get"]:
            result = json.loads(cli("bench", operation, run).stdout)
            assert result["successful"] == 9 and result["failed"] == 0, result
        key_acl = f"{bucket}/s3anvil/{run.name}/{0:016x}?acl"
        assert b"<Permission>FULL_CONTROL</Permission>" in s3(key_acl)
        if name == "ordinary":
            exercise_timeout(work, run, env)
            exercise_read_retries(work, run, env, s3(f"{bucket}/s3anvil/{run.name}/{0:016x}"))
            exercise_cleanup_fallback(work, run, env)
            for byte_range, length in (("19-137", 119), ("25-1000/74", 74)):
                for command in [("bench", "range", run),
                                ("distributed", "range", run, "--agent", "local", "--agent", "local")]:
                    result = json.loads(cli(*command, "--byte-range", byte_range, "--requests", "27").stdout)
                    assert result["successful"] == 27 and result["bytes"] == 27 * length, result
            assert cli("bench", "range", run, "--byte-range", "4095-4096", check=False).returncode
            assert cli("bench", "get", run, "--byte-range", "0-10", check=False).returncode
            samples = []
            for _ in range(2):
                result = json.loads(cli("bench", "get", run, "--key-order", "random",
                                        "--requests", "27", "--concurrency", "1", "--trace").stdout)
                assert result["successful"] == 27 and result["bytes"] == 27*4096, result
                trace = next(run.glob(f"trace-{result['trace_id']}-*.tsv.zst"))
                rows = subprocess.check_output(["zstdcat", trace], text=True).splitlines()[1:]
                samples.append([int(row.split("\t")[1]) for row in rows])
            assert samples[0] == samples[1] and samples[0] != list(range(9))*3
            assert len(set(samples[0])) > 1 and all(0 <= n < 9 for n in samples[0])
            assert cli("test", run, "--key-order", "random", check=False).returncode
            shuffled = json.loads(cli("distributed", "get", run, "--key-order", "shuffled", "--trace",
                                      "--concurrency", "4", "--agent", "local", "--agent", "local").stdout)
            keys = []
            for trace in run.glob(f"trace-{shuffled['trace_id']}-*.tsv.zst"):
                for row in subprocess.check_output(["zstdcat", trace], text=True).splitlines()[1:]:
                    index, key = map(int, row.split("\t")[:2])
                    assert key % 2 == index % 2
                    keys.append(key)
            assert sorted(keys) == list(range(9)), keys
        part_sizes = ["--part-size", "5242887", "--min-part-size", "5242881",
                      "--checksum", "sha256"] if name == "versioned" else []
        multipart_run = Path(cli("bench", "multipart-put", "--bucket", name, "--endpoint", endpoint,
                                 "--objects", "1", "--size", "8388609", "--part-concurrency",
                                 "2" if name == "versioned" else "1", "--output", str(work/"runs"),
                                 *part_sizes).stdout.splitlines()[0])
        assert json.loads(cli("test", multipart_run).stdout)["bytes"] == 8388609
        parts = json.loads(cli("bench", "multipart", multipart_run, "--requests", "2").stdout)
        assert parts["successful"] == 2 and parts["bytes"] == 8388609, parts
        orphan = f"{bucket}/s3anvil/{multipart_run.name}/orphan"
        s3("-X", "POST", orphan+"?uploads")
        cli("clean", multipart_run)
        assert multipart_run.name.encode() not in s3(bucket+"?uploads")
        suite = [json.loads(row) for row in cli("suite", run).stdout.splitlines()]
        assert len(suite) == 4 and [r["status"] for r in suite[:3]] == ["pass"]*3
        assert suite[-1]["status"] == ("pass" if name == "versioned" else "unsupported")
        if name == "ordinary":
            extra = [json.loads(row) for row in cli("suite", run, "--extended").stdout.splitlines()[4:]]
            assert {row["case"]: row["status"] for row in extra} == {
                case: "unsupported" if case == "legal-hold" else "pass" for case in EXTENDED_CASES
            }, extra
        versioned = ["bench", "versioned-mixed", run, "--requests", "100", "--concurrency", "1",
                     "--trace"]
        if name == "versioned":
            report = json.loads(cli(*versioned).stdout)
            assert report["successful"] == 100 and report["failed"] == 0, report
            assert report["bytes"] == (45 + 15)*4096, report
            files = list(run.glob(f"trace-{report['trace_id']}-*.tsv.zst"))
            assert len(files) == 1, files
            rows = subprocess.check_output(["zstdcat", files[0]], text=True).splitlines()[1:]
            ops = [row.split("\t")[2] for row in rows]
            assert {op: ops.count(op) for op in set(ops)} == {"Get": 45, "Stat": 30, "Put": 15, "Delete": 10}
            key = f"{bucket}?versions&prefix=s3anvil/{run.name}/"
            versions = s3(key)
            assert versions.count(b".versions-") == 9 + 15 - 10, versions

            remote = json.loads(cli("distributed", "versioned-mixed", run, "--agent", "local",
                                    "--agent", "local", "--requests", "72", "--concurrency", "3",
                                    "--mix", "get=2,stat=1,put=2,delete=1").stdout)
            assert remote["successful"] == 72 and remote["bytes"] == (24 + 24)*4096, remote
        else:
            rejected = cli(*versioned, check=False)
            assert rejected.returncode and "enabled versioned bucket" in rejected.stderr, rejected
        mixed = json.loads(cli("bench", "mixed", run, "--requests", "50", "--mix", "get=1,put=1,stat=1,list=1,range=1").stdout)
        assert mixed["successful"] == 50, mixed
        trace = json.loads(cli("bench", "mixed", run, "--requests", "100", "--trace", "--mix", "get=77,put=23").stdout)
        assert trace["successful"] == 100
        records = []
        for f in run.glob(f"trace-{trace['trace_id']}-*.tsv.zst"):
            records.extend(subprocess.check_output(["zstdcat", f],text=True).splitlines()[1:])
        assert len(records) == 100 and sum(r.split("\t")[2] == "Put" for r in records) == 23
        distributed = json.loads(cli("distributed", "get", run, "--agent", "local", "--agent", "local",
                                     "--concurrency", "3", "--requests", "27").stdout)
        assert distributed["successful"] == 27 and distributed["bytes"] == 27*4096
        traced_cmd = ["distributed", "get", run, "--agent", "local", "--agent", "local",
                      "--trace", "--concurrency", "3"]
        traced = json.loads(cli(*traced_cmd, "--requests", "27").stdout)
        assert traced["successful"] == 27 and traced["bytes"] == 27*4096
        paths = list(run.glob(f"trace-{traced['trace_id']}-*.tsv.zst"))
        assert len(paths) == 3, paths
        shard_counts = [0, 0]
        all_indices = []
        for path in paths:
            shard = int(path.name.split("-")[-2])
            records = subprocess.check_output(["zstdcat", path], text=True).splitlines()[1:]
            indices = [int(row.split("\t", 1)[0]) for row in records]
            assert all(index % 2 == shard for index in indices), records
            shard_counts[shard] += len(indices)
            all_indices.extend(indices)
        assert sorted(all_indices) == list(range(27)) and shard_counts == [14, 13]
        if name == "ordinary":
            traced_partial = interrupt([CLI, *traced_cmd, "--rate", "16", "--requests", "1000"], env)
            assert traced_partial["interrupted"] and traced_partial["cancelled"] > 0, traced_partial
            paths = list(run.glob(f"trace-{traced_partial['trace_id']}-*.tsv.zst"))
            records = sum(len(subprocess.check_output(["zstdcat", p], text=True).splitlines()) - 1 for p in paths)
            assert records == traced_partial["completed"] > 0, traced_partial
        paced = json.loads(cli("bench", "get", run, "--rate", "1000000", "--requests", "64", "--concurrency", "1").stdout)
        assert paced["successful"] + paced["missed"] == 64 and paced["missed"] > 0
        if name == "ordinary":
            for command in (["bench", "get", run], ["distributed", "get", run, "--agent", "local", "--agent", "local"]):
                timed = json.loads(cli(*command, "--duration", "1", "--concurrency", "2").stdout)
                assert timed["scheduled"] == timed["started"] == timed["successful"] > 9, timed
                assert timed["cancelled"] == timed["unaccounted"] == 0, timed
                assert timed["elapsed_s"] >= 1 and not timed["interrupted"], timed
                timed_rate = json.loads(cli(*command, "--duration", "1", "--rate", "16", "--concurrency", "2").stdout)
                assert timed_rate["successful"] > 0 and timed_rate["successful"] + timed_rate["missed"] == 16, timed_rate
                stopped = interrupt([CLI, *command, "--duration", "30", "--concurrency", "2"], env)
                assert stopped["interrupted"] and 0 < stopped["successful"] <= stopped["started"] == stopped["scheduled"], stopped
                assert stopped["elapsed_s"] < 30 and stopped["unaccounted"] == 0, stopped
            assert cli("bench", "get", run, "--duration", "1", "--requests", "9", check=False).returncode
            for pacing in ([], ["--rate", "24"]):
                steady_run = json.loads(cli("bench", "get", run, "--duration", "8", "--autoterm",
                                            "--autoterm-window", "2", "--autoterm-tolerance", "50",
                                            "--concurrency", "2", *pacing).stdout)
                assert steady_run["stable"] and not steady_run["interrupted"], steady_run
                assert 2 <= steady_run["elapsed_s"] < 8 and steady_run["successful"] > 0, steady_run
                assert steady_run["scheduled"] == steady_run["completed"] + steady_run["missed"], steady_run
                assert steady_run["cancelled"] == steady_run["unaccounted"] == 0, steady_run
            timed_out = json.loads(cli("bench", "get", run, "--duration", "1", "--autoterm").stdout)
            assert not timed_out["stable"] and timed_out["elapsed_s"] >= 1, timed_out
            assert cli("bench", "get", run, "--autoterm", "--requests", "9", check=False).returncode
            for trace in ([], ["--trace"]):
                report = json.loads(cli("distributed", "get", run, "--agent", "local", "--agent", "local",
                                        "--duration", "8", "--rate", "24", "--autoterm", "--autoterm-window", "2",
                                        "--autoterm-tolerance", "50", "--concurrency", "2", "--ttfb", *trace).stdout)
                assert report["stable"] and not report["interrupted"] and 2 <= report["elapsed_s"] < 8, report
                assert report["successful"] > 0 and report["scheduled"] == report["completed"] + report["missed"], report
                assert report["cancelled"] == report["unaccounted"] == 0, report
                assert report["ttfb"]["samples"] == report["successful"], report
                if trace:
                    paths = list(run.glob(f"trace-{report['trace_id']}-*.tsv.zst"))
                    assert len(paths) == 2, paths
                    assert sum(len(subprocess.check_output(["zstdcat", path]).splitlines()) - 1
                               for path in paths) == report["completed"], report
            dropped = Path(cli("bench", "put", "--endpoint", endpoint, "--bucket", name, "--objects", "2",
                               "--output", work/"runs").stdout.splitlines()[0])
            s3("-X", "DELETE", f"{bucket}/s3anvil/{dropped.name}/{1:016x}")
            timed = cli("distributed", "get", dropped, "--agent", "local", "--agent", "local",
                        "--duration", "4", "--rate", "24", "--autoterm", "--autoterm-window", "2",
                        "--autoterm-tolerance", "50", "--concurrency", "2", check=False)
            failed = json.loads(timed.stdout)
            assert timed.returncode and not failed["stable"] and failed["elapsed_s"] >= 4, failed
            assert failed["failed"] > 0 and failed["successful"] > 0 and failed["unaccounted"] == 0, failed
            cli("clean", dropped)
            measured = []
            for _ in range(2):
                result = json.loads(cli("bench", "get", run, "--requests", "13", "--ttfb", "--trace").stdout)
                trace, = run.glob(f"trace-{result['trace_id']}-0.tsv.zst")
                rows = subprocess.check_output(["zstdcat", trace], text=True).splitlines()
                assert rows[0].endswith("\tttfb_us") and all(row.split("\t")[-1].isdigit() for row in rows[1:])
                measured.append(next(path for path in run.glob("Get-*.json")
                                     if json.loads(path.read_text())["trace_id"] == result["trace_id"]))
            merged = json.loads(cli("merge", *measured).stdout)
            assert sum(n for _, n in merged["first_byte_us"]) == merged["successful"] == 26, merged
            captured = json.loads(cli("compare", measured[0], measured[0], "--max-ttfb-p99-ratio", "1").stdout)
            assert captured["ttfb"]["p99_ratio"] == 1, captured
            limited = cli("compare", measured[0], measured[0], "--max-ttfb-p99-ratio", "0.99", check=False)
            assert limited.returncode and "first-byte p99" in limited.stderr and json.loads(limited.stdout)["ttfb"]["p99_ratio"] == 1
            scenario = work/"duration.json"
            spec = {"version": 1, "dataset": {"bucket": name, "endpoint": endpoint, "objects": 3,
                    "size": 512, "seed": 1, "concurrency": 2, "virtual_host": False,
                    "output": str(work/"runs"), "load": {"duration_s": 1, "rate": 12}},
                    "phases": ["put", "get"], "cleanup": True}
            scenario.write_text(json.dumps(spec))
            lines = cli("run", scenario).stdout.splitlines()
            prepare, put, get = (json.loads(row) for row in lines[1:])
            assert prepare["successful"] == 3 and put["scheduled"] == get["scheduled"] == 12
            assert Path(lines[0]).name.encode() not in s3(bucket+"?versions")
            spec["dataset"]["load"]["requests"] = 3
            scenario.write_text(json.dumps(spec))
            assert cli("run", scenario, check=False).returncode
            spec["dataset"].pop("load")
            spec["dataset"]["size"] = {"$var": "SIZE"}
            spec["warmup"] = [{"op": "get", "agents": ["local", "local"], "load": {"requests": 2}}]
            spec["phases"] = ["put", {"op": "mixed", "agents": ["local", "local"],
                                     "load": {"requests": {"$var": "READS"}}}]
            scenario.write_text(json.dumps(spec))
            missing = cli("run", scenario, "--var", "SIZE=256", check=False)
            assert missing.returncode and "missing variable READS" in missing.stderr and not missing.stdout
            lines = cli("run", scenario, "--var", "SIZE=256", "--var", "READS=7").stdout.splitlines()
            phase_dir = Path(lines[0])
            put, warmup, mixed = (json.loads(row) for row in lines[1:])
            assert put["successful"] == 3 and warmup["successful"] == 2 and mixed["bytes"] == 7*256
            assert json.loads(next((phase_dir/"warmup").glob("distributed-*.json")).read_text())["agents"] == 2
            assert json.loads(next(phase_dir.glob("distributed-Mixed-*.json")).read_text())["agents"] == 2
            assert phase_dir.name.encode() not in s3(bucket+"?versions")
            spec.pop("warmup")
            spec["phases"] = ["put", "delete", {"op": "get", "agents": ["local", "local"]}, "stat"]
            scenario.write_text(json.dumps(spec))
            failed = cli("run", scenario, "--var", "SIZE=256", check=False)
            lines = failed.stdout.splitlines()
            assert failed.returncode and [json.loads(row)["op"] for row in lines[1:]] == ["put", "delete", "get"], failed
            assert Path(lines[0]).name.encode() not in s3(bucket+"?versions")
        for command in (["bench", "get", run], ["distributed", "get", run, "--agent", "local", "--agent", "local"]):
            interrupted = interrupt([CLI, *command, "--rate", "20", "--requests", "1000", "--concurrency", "2"], env)
            assert interrupted["cancelled"] > 0 and interrupted["successful"] > 0, interrupted
            assert sum(interrupted[k] for k in ["successful", "failed", "missed", "cancelled"]) == 1000, interrupted
        file = next(f for f in run.glob("Get-*.json") if json.loads(f.read_text())["scheduled"] == 9)
        assert sum(n for _, n in json.loads(file.read_text())["latency_us"]) == 9
        assert json.loads(cli("analyze", file).stdout)["bytes"] == 9 * 4096
        # As after `| head -n 1`, which has closed the pipe.
        reader, writer = os.pipe()
        os.close(reader)
        subprocess.run([CLI, "analyze", file], env=env, stdout=writer, check=True)
        os.close(writer)
        assert json.loads(cli("compare", file, file).stdout)["throughput_ratio"] == 1
        compared = json.loads(cli("compare", file, file, "--min-throughput-ratio", "1", "--max-p99-ratio", "1").stdout)
        assert compared["p99_ratio"] == 1, compared
        for option, threshold, failure in (("--min-throughput-ratio", "1.01", "throughput ratio"),
                                           ("--max-p99-ratio", "0.99", "p99 latency")):
            rejected = cli("compare", file, file, option, threshold, check=False)
            assert rejected.returncode and failure in rejected.stderr and json.loads(rejected.stdout)["throughput_ratio"] == 1
        assert cli("compare", file, file, "--max-p99-ratio", "NaN", check=False).returncode
        cli("bench", "get", run)
        get_results = [f for f in run.glob("Get-*.json") if json.loads(f.read_text())["scheduled"] == 9]
        assert len(get_results) == 2, get_results
        merged = json.loads(cli("merge", *get_results).stdout)
        assert merged["successful"] == merged["scheduled"] == 18
        assert merged["bytes"] == 18*4096 and sum(count for _, count in merged["latency_us"]) == 18
        assert merged["elapsed_s"] == sum(json.loads(f.read_text())["elapsed_s"] for f in get_results)
        assert cli("merge", file, next(run.glob("Stat-*.json")), check=False).returncode
        key = f"s3anvil/{run.name}/{0:016x}"
        s3("-X", "PUT", "-d", "x"*4096, f"{bucket}/{key}")
        broken = cli("test", run, check=False)
        assert broken.returncode and json.loads(broken.stdout)["failed"] == 1, broken
        cli("clean", run)
        cli("clean", run)
        assert s3(bucket+"/sentinel") == b"keep"
        assert b"s3anvil/" not in s3(bucket+"?versions")
        assert b"s3anvil/" not in s3(bucket+"?list-type=2")

    multi = Path(cli("bench", "put", "--endpoint", endpoint, "--bucket", "ordinary",
                     "--additional-bucket", "versioned", "--objects", "9", "--size", "128",
                     "--min-size", "64", "--output", str(work/"runs")).stdout.splitlines()[0])
    for index in range(9):
        bucket_name = ["ordinary", "versioned"][index % 2]
        other = ["versioned", "ordinary"][index % 2]
        key = f"s3anvil/{multi.name}/{index:016x}"
        assert 64 <= len(s3(f"{endpoint}/{bucket_name}/{key}")) <= 128
        assert subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                               "--user", "anvil:objelith-secret", f"{endpoint}/{other}/{key}"],
                              capture_output=True).returncode == 22
    for command in [("test", multi), ("distributed", "get", multi, "--agent", "local", "--agent", "local")]:
        assert json.loads(cli(*command).stdout)["successful"] == 9
    scan = json.loads(cli("bench", "list-scan", multi, "--list-page-size", "1").stdout)
    assert scan["successful"] == 1, scan
    copy = ("bench", "copy", multi, "--read-scope", "0-0@0-0", "--requests", "1")
    assert cli(*copy, "--copy-to-bucket", "2", check=False).returncode
    copied = json.loads(cli(*copy, "--copy-to-bucket", "1").stdout)
    assert copied["successful"] == 1, copied
    source = f"s3anvil/{multi.name}/{0:016x}"
    assert s3(f"{endpoint}/versioned/{source}.copy") == s3(f"{endpoint}/ordinary/{source}")
    distributed_copy = cli("distributed", "copy", multi, "--copy-to-bucket", "0",
                           "--agent", "local", "--agent", "local")
    assert json.loads(distributed_copy.stdout)["successful"] == 9, distributed_copy
    for index in range(9):
        origin = ["ordinary", "versioned"][index % 2]
        key = f"s3anvil/{multi.name}/{index:016x}"
        assert s3(f"{endpoint}/ordinary/{key}.copy") == s3(f"{endpoint}/{origin}/{key}")
    rows = [json.loads(row) for row in cli("suite", multi).stdout.splitlines()]
    assert [row["bucket"] for row in rows] == ["ordinary"]*4 + ["versioned"]*4, rows
    assert cli("bench", "delete", multi, "--delete-batch-size", "3", "--requests", "5", check=False).returncode
    deleted = json.loads(cli("distributed", "delete", multi, "--agent", "local", "--agent", "local",
                             "--delete-batch-size", "3", "--concurrency", "4").stdout)
    assert deleted["successful"] == deleted["scheduled"] == 4, deleted
    for name in ["ordinary", "versioned"]:
        listing = ElementTree.fromstring(s3(f"{endpoint}/{name}?list-type=2&prefix=s3anvil/{multi.name}/"))
        assert all(obj.text.endswith(".copy") or len(obj.text.split("/")[-1]) != 16
                   for obj in listing.findall("./{*}Contents/{*}Key"))
    cli("clean", multi)
    cli("clean", multi)
    for name in ["ordinary", "versioned"]:
        assert multi.name.encode() not in s3(f"{endpoint}/{name}?versions")
        assert s3(f"{endpoint}/{name}/sentinel") == b"keep"

    bucket = endpoint + "/locked"
    s3("-X", "PUT", "-H", "x-amz-bucket-object-lock-enabled: true", bucket)
    run = Path(cli("bench", "put", "--bucket", "locked", "--endpoint", endpoint, "--objects", "1",
                   "--output", str(work/"runs")).stdout.splitlines()[0])
    extra = [json.loads(row) for row in cli("suite", run, "--extended").stdout.splitlines()[4:]]
    assert {row["case"] for row in extra} == EXTENDED_CASES, extra
    assert all(row["status"] == "pass" for row in extra), extra
    result = json.loads(cli("bench", "retention", run).stdout)
    assert result["successful"] == 1, result
    key = f"{bucket}/s3anvil/{run.name}/{0:016x}"
    assert b"<Mode>GOVERNANCE</Mode>" in s3(key+"?retention")
    s3("-X", "PUT", "-d", "unprotected", key+"-unprotected")
    assert cli("clean", run, check=False).returncode
    partial = s3(bucket+"?versions")
    assert f"s3anvil/{run.name}/{0:016x}".encode() in partial and b"-unprotected" not in partial, partial
    cli("clean", run, "--bypass-governance")
    assert run.name.encode() not in s3(bucket+"?versions")

    scenario = work/"managed.json"
    spec = {"version": 1, "dataset": {"managed_buckets": 2, "endpoint": endpoint, "objects": 4,
            "size": 256, "seed": 1, "concurrency": 2, "virtual_host": False, "output": str(work/"runs")},
            "phases": ["put", {"parallel": [
                {"op": "get", "agents": ["local", "local"], "load": {"requests": 12}},
                {"op": "stat", "load": {"requests": 5}},
            ]}]}
    scenario.write_text(json.dumps(spec))
    result = cli("run", scenario)
    lines = result.stdout.splitlines()
    managed = Path(lines[0])
    assert {entry["op"]: entry["successful"] for entry in map(json.loads, lines[1:])} == {
        "put": 4, "get": 12, "stat": 5,
    }, result
    manifest = json.loads((managed/"manifest.json").read_text())
    names = [manifest["bucket"], *manifest["additional_buckets"]]
    assert manifest["managed_buckets"] and names == [f"s3anvil-{managed.name}-{i}" for i in range(2)]
    for i, name in enumerate(names):
        assert len(s3(f"{endpoint}/{name}/s3anvil/{managed.name}/{i:016x}")) == 256
    with subprocess.Popen([CLI, "serve", managed, "--listen", "127.0.0.1:0"],
                          env=env, stdout=subprocess.PIPE, text=True) as server:
        try:
            url = server.stdout.readline().strip()
            with urlopen(url+"/results.json", timeout=5) as response:
                reports = json.load(response)
            assert {row["summary"]["op"] for row in reports} == {"put", "get", "stat"}, reports
            assert {row["file"].rsplit("/", 1)[0] for row in reports if "/" in row["file"]} == {
                "stage-2/group-1", "stage-2/group-2",
            }, reports
        finally:
            server.terminate()
            assert server.wait(timeout=5) == 0
    external = f"{endpoint}/{names[0]}/external"
    for operation in ("bucket-acl-get", "bucket-tagging"):
        assert json.loads(cli("bench", operation, managed).stdout)["successful"] == 4
    for name in names:
        assert b"<Permission>FULL_CONTROL</Permission>" in s3(f"{endpoint}/{name}?acl")
        assert managed.name.encode() in s3(f"{endpoint}/{name}?tagging")
    assert cli("bench", "bucket-tagging", run, check=False).returncode
    s3("-X", "PUT", "--data-binary", "keep", external)
    assert cli("clean", managed, check=False).returncode
    assert s3(external) == b"keep"
    assert names[1].encode() not in s3(endpoint)
    s3("-X", "DELETE", external)
    cli("clean", managed)
    cli("clean", managed)
    assert all(name.encode() not in s3(endpoint) for name in names)

    spec["cleanup"] = True
    spec["phases"] += ["delete", "get", "stat"]
    scenario.write_text(json.dumps(spec))
    failed = cli("run", scenario, check=False)
    lines = failed.stdout.splitlines()
    assert failed.returncode and [json.loads(row)["op"] for row in lines[-2:]] == ["delete", "get"], failed
    assert Path(lines[0]).name.encode() not in s3(endpoint)

    fresh = cli("bench", "put", "--bucket", "ordinary", "--endpoint", endpoint, "--objects", "2",
                "--size", "32", "--requests", "5", "--fresh-keys", "--output", work/"runs")
    path, summary = fresh.stdout.splitlines()
    run = Path(path)
    assert json.loads(summary)["bytes"] == 5 * 32
    upload = f"{endpoint}/ordinary?list-type=2&prefix=s3anvil/{run.name}/"
    assert s3(upload).count(b"<Key>") == 5
    assert cli("test", run, check=False).returncode
    repeat = json.loads(cli("distributed", "put", run, "--agent", "local", "--agent", "local",
                            "--requests", "6", "--fresh-keys").stdout)
    assert repeat["successful"] == 6 and s3(upload).count(b"<Key>") == 11, repeat
    cli("clean", run)
    assert b"<Key>" not in s3(upload)

    sample = cli("bench", "put", "--bucket", "ordinary", "--endpoint", endpoint, "--objects", "24",
                 "--size-weights", "128:2,64:1", "--zero-payload", "--output", work/"runs")
    path, summary = sample.stdout.splitlines()
    run = Path(path)
    manifest = json.loads((run/"manifest.json").read_text())
    assert manifest["size_weights"] == "64:1,128:2" and manifest["zero_payload"]
    prefix = f"s3anvil/{run.name}/"
    listing = ElementTree.fromstring(s3(f"{endpoint}/ordinary?list-type=2&prefix={prefix}"))
    sizes = [int(value.text) for value in listing.findall("./{*}Contents/{*}Size")]
    assert len(sizes) == 24 and set(sizes) == {64, 128}, sizes
    assert sum(sizes) == json.loads(summary)["bytes"] == json.loads(cli("test", run).stdout)["bytes"]
    mixed = json.loads(cli("bench", "mixed", run, "--concurrency", "1", "--requests", "30",
                           "--sequence", "list,put,get").stdout)
    assert mixed["successful"] == 30, mixed
    key = f"{endpoint}/ordinary/{prefix}{0:016x}"
    assert s3(key) == bytes(sizes[0])
    assert cli("bench", "range", run, "--byte-range", "10-70", check=False).returncode
    s3("-X", "PUT", "--data-binary", "z"*sizes[0], key)
    assert cli("test", run, check=False).returncode
    cli("clean", run)

    sample = cli("bench", "put", "--bucket", "ordinary", "--endpoint", endpoint, "--objects", "1",
                 "--checksum", "sha256", "--sse-s3", "--output", work/"runs")
    run = Path(sample.stdout.splitlines()[0])
    key = f"{endpoint}/ordinary/s3anvil/{run.name}/{0:016x}"
    digest = base64.b64encode(hashlib.sha256(s3(key)).digest())
    headers = s3("-I", "-H", "x-amz-checksum-mode: ENABLED", key)
    assert b"x-amz-checksum-sha256: " + digest in headers
    assert b"x-amz-server-side-encryption: AES256" in headers
    tested = json.loads(cli("test", run, "--ttfb").stdout)
    assert tested["bytes"] == 4096 and tested["ttfb"]["samples"] == 1, tested
    assert json.loads(cli("bench", "stat", run).stdout)["successful"] == 1
    cli("clean", run)

    subprocess.run([sys.executable, Path(__file__).with_name("providers.py"), "--output", work/"runs", "kms",
                    "--bucket", "ordinary", "--endpoint", endpoint, "--key-id", "fixture-key",
                    "--wrong-key-id", "other-fixture-key"], env=env, check=True, timeout=30)
    kms = ["--bucket", "ordinary", "--endpoint", endpoint, "--sse-kms-key-id", "anvil-fixture-key",
           "--objects", "1", "--output", work/"runs"]
    for operation, size in (("put", 4096), ("multipart-put", 8 * 1024**2 + 3)):
        uploaded = cli("bench", operation, *kms, "--size", str(size))
        run = Path(uploaded.stdout.splitlines()[0])
        manifest = json.loads((run/"manifest.json").read_text())
        assert manifest["version"] == 2 and manifest["sse_kms_key_id"] == "anvil-fixture-key", manifest
        key = f"{endpoint}/ordinary/s3anvil/{run.name}/{0:016x}"
        metadata = s3("-I", key)
        assert b"x-amz-server-side-encryption: aws:kms" in metadata
        assert b"x-amz-server-side-encryption-aws-kms-key-id: anvil-fixture-key" in metadata
        assert json.loads(cli("test", run).stdout)["bytes"] == size
        assert json.loads(cli("bench", "stat", run).stdout)["successful"] == 1
        assert json.loads(cli("bench", "range", run, "--byte-range", "1-10").stdout)["bytes"] == 10
        if operation == "multipart-put":
            assert json.loads(cli("bench", "multipart", run, "--requests", "2").stdout)["bytes"] == size
        else:
            agent = json.loads(cli("distributed", "get", run, "--agent", "local", "--ttfb").stdout)
            assert agent["bytes"] == size and agent["ttfb"]["samples"] == 1, agent
            cli("bench", "copy", run)
            assert b"x-amz-server-side-encryption-aws-kms-key-id: anvil-fixture-key" in s3("-I", key+".copy")
            original = s3(key)
            assert s3(key+".copy") == original
            data = work/"kms-original"
            data.write_bytes(original)
            s3("-X", "PUT", "-H", "x-amz-server-side-encryption: aws:kms",
               "-H", "x-amz-server-side-encryption-aws-kms-key-id: different-key",
               "--data-binary", f"@{data}", key)
            wrong = json.loads(cli("test", run, check=False).stdout)
            assert wrong["failed"] == 1 and "different SSE-KMS key ID" in wrong["first_error"], wrong
        cli("clean", run)

    large_size = 96 * 1024**2 + 3
    sample = cli("bench", "multipart-put", "--bucket", "ordinary", "--endpoint", endpoint,
                 "--objects", "1", "--checksum", "crc64nvme", "--sse-s3", "--size", str(large_size),
                 "--output", work/"runs")
    run = Path(sample.stdout.splitlines()[0])
    assert json.loads(cli("test", run).stdout)["bytes"] == large_size
    cli("clean", run)

    put = ("bench", "multipart-put", "--bucket", "ordinary", "--endpoint", endpoint,
           "--objects", "1", "--output", work/"runs")
    required = dict(env, AWS_REQUEST_CHECKSUM_CALCULATION="when_required")
    fallback_size = 8 * 1024**2 + 3
    fallback = cli(*put, "--size", str(fallback_size), environ=required)
    run = Path(fallback.stdout.splitlines()[0])
    assert json.loads(cli("test", run, environ=required).stdout)["bytes"] == fallback_size
    cli("clean", run, environ=required)
    excessive = cli(*put, "--size", str(10_001 * 8 * 1024**2), check=False)
    assert excessive.returncode and "multipart limit" in excessive.stderr and not excessive.stdout
    sample = cli(*put, "--size", str(large_size), "--part-size", "5242891",
                 "--min-part-size", "5242881", "--part-concurrency", "2")
    run = Path(sample.stdout.splitlines()[0])
    assert json.loads(sample.stdout.splitlines()[1])["bytes"] == large_size
    assert json.loads(cli("test", run).stdout)["bytes"] == large_size
    exact_range = ("bench", "range", run, "--byte-range", f"{large_size - 1003}-{large_size - 1}")
    assert json.loads(cli(*exact_range).stdout)["bytes"] == 1003
    assert cli("bench", "atomic", run, check=False).returncode
    damaged = work/"large-corruption"
    with damaged.open("wb") as stream:
        stream.truncate(large_size)
    key = f"{endpoint}/ordinary/s3anvil/{run.name}/{0:016x}"
    s3("-X", "PUT", "--data-binary", f"@{damaged}", key)
    assert json.loads(cli("test", run, check=False).stdout)["failed"] == 1
    assert json.loads(cli(*exact_range, check=False).stdout)["failed"] == 1
    cli("clean", run)

    csv = "alpha,7\nbeta,8\ngamma,7\n"
    for name in ("1.csv", "2.csv"):
        s3("-X", "PUT", "--data-binary", csv, f"{endpoint}/ordinary/select/{name}")
    discovery = ("discover", "--endpoint", endpoint, "--bucket", "ordinary", "--prefix", "select/",
                 "--output", work/"runs")
    expression = "SELECT _1 FROM S3Object WHERE _2 = '7'"
    expected = b"alpha\ngamma\n"
    digest = hashlib.sha256(expected).hexdigest()
    args = (*discovery, "--select-query", expression)
    assert cli(*args, "--anonymous", check=False).returncode
    assert cli(*args, "--select-sha256", "123", check=False).returncode
    selection = Path(cli(*args, "--select-sha256", digest).stdout.strip())
    for command in [("bench", "select", selection),
                    ("distributed", "select", selection, "--agent", "local", "--agent", "local")]:
        report = json.loads(cli(*command).stdout)
        assert report["successful"] == 2 and report["bytes"] == 2 * len(expected), report
    mismatched = Path(cli(*args, "--select-sha256", "0" * 64).stdout.strip())
    result = cli("bench", "select", mismatched, check=False)
    report = json.loads(result.stdout)
    assert result.returncode and report["failed"] == 2 and "SHA-256 mismatch" in report["first_error"], report
    assert s3(f"{endpoint}/ordinary/select/1.csv") == csv.encode()

    jsonl = b'{"label":"alpha"}\n{"label":"beta"}\n'
    s3("-X", "PUT", "--data-binary", jsonl, f"{endpoint}/ordinary/select-json/data.jsonl")
    selection = Path(cli("discover", "--endpoint", endpoint, "--bucket", "ordinary", "--prefix", "select-json/",
                         "--output", work/"runs", "--select-query", "SELECT * FROM S3Object",
                         "--select-input", "json-lines", "--select-output", "json",
                         "--select-sha256", hashlib.sha256(jsonl).hexdigest()).stdout.strip())
    assert json.loads(cli("bench", "select", selection).stdout)["bytes"] == len(jsonl)

    corpus = {"outside/alpha": "a"*30, "outside/b +%": "b"*20, "outside/charlie": "c"*10}
    for key, body in corpus.items():
        s3("-X", "PUT", "--data-binary", body, f"{endpoint}/ordinary/{quote(key)}")
    output = cli("discover", "--endpoint", endpoint, "--bucket", "ordinary", "--prefix", "outside/",
                 "--limit", "2", "--output", work/"runs")
    run = Path(output.stdout.strip())
    manifest = json.loads((run/"manifest.json").read_text())
    assert manifest["existing_objects"] == [{"key": key, "size": len(body)}
                                            for key, body in list(corpus.items())[:2]]
    assert json.loads(cli("bench", "stat", run).stdout)["successful"] == 2
    assert json.loads(cli("distributed", "get", run, "--size-only", "--agent", "local",
                          "--agent", "local").stdout)["bytes"] == 50
    assert json.loads(cli("bench", "range", run, "--size-only", "--byte-range", "10-19").stdout)["bytes"] == 20
    for command in [("clean", run), ("suite", run), ("bench", "delete", run), ("test", run)]:
        assert cli(*command, check=False).returncode
    for key, body in corpus.items():
        assert s3(f"{endpoint}/ordinary/{quote(key)}") == body.encode()
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Principal": "*", "Action": "s3:ListBucket",
         "Resource": "arn:aws:s3:::ordinary", "Condition": {"StringLike": {"s3:prefix": "outside/*"}}},
        {"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject",
         "Resource": "arn:aws:s3:::ordinary/outside/*"},
    ]}
    policy_url = f"{endpoint}/ordinary?policy"
    s3("-X", "PUT", "--data-binary", json.dumps(policy), policy_url)
    unsigned = dict(env, AWS_ACCESS_KEY_ID="invalid", AWS_SECRET_ACCESS_KEY="invalid")

    def public_cli(*args):
        return subprocess.check_output([CLI, *args], env=unsigned, text=True, timeout=15)

    discovered = public_cli("discover", "--endpoint", endpoint, "--bucket", "ordinary", "--prefix", "outside/",
                            "--anonymous", "--output", work/"runs").strip()
    assert json.loads(public_cli("bench", "get", discovered, "--size-only"))["bytes"] == 60
    s3("-X", "DELETE", policy_url)
    denied = subprocess.run([CLI, "bench", "get", discovered, "--size-only"], env=unsigned,
                            text=True, capture_output=True, timeout=15)
    assert denied.returncode and json.loads(denied.stdout)["failed"] == 3, denied

    sample = cli("bench", "put", "--managed-buckets", "4", "--endpoint", endpoint, "--objects", "17",
                 "--size", "32", "--output", work/"runs")
    run = Path(sample.stdout.splitlines()[0])
    command = ("distributed", "mixed", run, "--agent", "local", "--agent", "local",
               "--requests", "30", "--mix", "get=2,put=1", "--trace")
    measured = json.loads(cli(*command, "--read-scope", "1-8@0-1", "--write-scope", "8-16@2-3").stdout)
    assert measured["successful"] == 30, measured
    visits = {"Get": [], "Put": []}
    for path in run.glob(f"trace-{measured['trace_id']}-*.tsv.zst"):
        for row in subprocess.check_output(["zstdcat", path], text=True).splitlines()[1:]:
            index, key, op = row.split("\t")[:3]
            assert int(index) % 2 == int(key) % 2
            visits[op].append(int(key))
    assert len(visits["Get"]) == 20 and set(visits["Get"]) <= {1, 4, 5, 8}, visits
    assert len(visits["Put"]) == 10 and set(visits["Put"]) <= {10, 11, 14, 15}, visits
    rejected = cli(*command, "--read-scope", "0-0@0-0", check=False)
    assert rejected.returncode and "no keys on shard 1" in rejected.stderr, rejected
    cli("clean", run)

    sample = cli("bench", "put", "--bucket", "ordinary", "--endpoint", endpoint, "--objects", "3",
                 "--size", "512", "--post", "--output", work/"runs")
    path, summary = sample.stdout.splitlines()
    run = Path(path)
    assert json.loads(summary)["bytes"] == 1536
    assert json.loads(cli("test", run).stdout)["bytes"] == 1536
    assert cli("bench", "get", run, "--post", check=False).returncode
    cli("clean", run)

    sample = cli("bench", "put", "--bucket", "ordinary", "--endpoint", endpoint, "--objects", "3",
                 "--size", "32", "--cors-origin", "https://browser.example/", "--cors-method", "put",
                 "--output", work/"runs")
    run = Path(sample.stdout.splitlines()[0])
    cors = "<CORSConfiguration><CORSRule><AllowedOrigin>https://browser.example</AllowedOrigin>" \
           "<AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>"
    cors_url = f"{endpoint}/ordinary?cors"
    s3("-X", "PUT", "--data-binary", cors, cors_url)
    assert json.loads(public_cli("bench", "options", run))["successful"] == 3
    s3("-X", "DELETE", cors_url)
    denied = subprocess.run([CLI, "bench", "options", run], env=unsigned,
                            text=True, capture_output=True, timeout=15)
    assert denied.returncode and json.loads(denied.stdout)["failed"] == 3, denied
    cli("clean", run)


def exercise_timeout(work, source, env):
    observed = Event()
    release = Event()

    class StalledEndpoint(BaseHTTPRequestHandler):
        def do_GET(self):
            observed.set()
            release.wait(5)

    with HTTPServer(("127.0.0.1", 0), StalledEndpoint) as endpoint:
        run = work/"stalled"
        run.mkdir()
        manifest = json.loads((source/"manifest.json").read_text())
        manifest["endpoint"] = f"http://127.0.0.1:{endpoint.server_port}"
        (run/"manifest.json").write_text(json.dumps(manifest))
        server = Thread(target=endpoint.serve_forever)
        server.start()
        try:
            result = subprocess.run([CLI, "bench", "get", run, "--requests", "1",
                                     "--concurrency", "1", "--request-timeout-ms", "250"],
                                    env=env, text=True, capture_output=True, timeout=4)
            report = json.loads(result.stdout)
            assert observed.is_set() and result.returncode, result
            assert report["failed"] == 1 and report["cancelled"] == 0, report
            assert "timed out" in report["first_error"], report
        finally:
            release.set()
            endpoint.shutdown()
            server.join()


def exercise_read_retries(work, source, env, payload):
    replies = []
    unavailable = (503, b"<Error><Code>SlowDown</Code></Error>")
    delayed = False

    class FlakyEndpoint(BaseHTTPRequestHandler):
        def do_GET(self):
            status, body = replies.pop(0) if replies else unavailable
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            if status == 200:
                self.send_header("x-amz-checksum-sha256", base64.b64encode(hashlib.sha256(body).digest()).decode())
            self.end_headers()
            if status == 200 and delayed:
                self.wfile.write(body[:1])
                self.wfile.flush()
                time.sleep(0.12)
                body = body[1:]
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), FlakyEndpoint) as endpoint:
        run = work/"read-retries"
        run.mkdir()
        manifest = json.loads((source/"manifest.json").read_text())
        manifest["endpoint"] = f"http://127.0.0.1:{endpoint.server_port}"
        server = Thread(target=endpoint.serve_forever)
        server.start()
        try:
            def perform(statuses, *extra, retries=2):
                replies[:] = statuses
                result = subprocess.run([CLI, "bench", "get", run, "--requests", "1", "--read-retries", str(retries),
                                         *extra], env=env, text=True, capture_output=True, timeout=5)
                assert not replies, (replies, result.stderr)
                return result, json.loads(result.stdout)

            ready = (200, payload)
            for checksum in (None, "sha256"):
                manifest["checksum"] = checksum
                (run/"manifest.json").write_text(json.dumps(manifest))
                result, report = perform([unavailable, ready])
                assert result.returncode == 0 and report["retried"] == 1 and report["bytes"] == 4096, report
            manifest["checksum"] = None
            (run/"manifest.json").write_text(json.dumps(manifest))
            denied = (403, b"<Error><Code>AccessDenied</Code></Error>")
            corrupted = (200, bytes([payload[0] ^ 1])+payload[1:])
            for response in (denied, corrupted):
                result, report = perform([response], "--ttfb")
                assert result.returncode and report["failed"] == 1 and report["retried"] == report["ttfb"]["samples"] == 0, report
            delayed = True
            result, report = perform([ready], "--ttfb")
            assert result.returncode == 0 and report["ttfb"]["samples"] == 1, report
            assert report["p99_us"] - report["ttfb"]["p99_us"] >= 50_000, report
            result, report = perform([unavailable] * 3)
            assert result.returncode and report["failed"] == 1 and report["retried"] == 2, report
            result, report = perform([unavailable], "--retry-delay-ms", "1000", "--request-timeout-ms", "200")
            assert result.returncode and report["retried"] == 0 and "timed out" in report["first_error"], report
            timed = subprocess.run([CLI, "bench", "get", run, "--duration", "1", "--read-retries", "2",
                                    "--retry-delay-ms", "1500"], env=env, text=True, capture_output=True, timeout=5)
            report = json.loads(timed.stdout)
            assert timed.returncode and report["failed"] > 0 and report["retried"] == 0, report
            assert 1 <= report["elapsed_s"] < 2.5, report
        finally:
            endpoint.shutdown()
            server.join()


def exercise_cleanup_fallback(work, source, env):
    keys = [f"s3anvil/{source.name}/{index:016x}" for index in range(2)]
    versions = {key: "1" for key in (*keys, "unrelated")}
    deletes = []

    class LegacyEndpoint(BaseHTTPRequestHandler):
        def reply(self, status, body=b""):
            self.send_response(status)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
            if "uploads" in query:
                self.reply(200, b"<ListMultipartUploadsResult/>")
                return
            root = ElementTree.Element("ListVersionsResult")
            for key, version in versions.items():
                item = ElementTree.SubElement(root, "Version")
                ElementTree.SubElement(item, "Key").text = key
                ElementTree.SubElement(item, "VersionId").text = version
            self.reply(200, ElementTree.tostring(root))

        def do_POST(self):
            deletes.append("batch")
            self.reply(501, b"<Error><Code>NotImplemented</Code></Error>")

        def do_DELETE(self):
            path = urlsplit(self.path)
            key = unquote(path.path).lstrip("/").split("/", 1)[1]
            assert parse_qs(path.query)["versionId"] == [versions.pop(key)]
            deletes.append(key)
            self.reply(204)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), LegacyEndpoint) as endpoint:
        run = work/"clean-fallback"
        run.mkdir()
        manifest = json.loads((source/"manifest.json").read_text())
        manifest["endpoint"] = f"http://127.0.0.1:{endpoint.server_port}"
        (run/"manifest.json").write_text(json.dumps(manifest))
        server = Thread(target=endpoint.serve_forever)
        server.start()
        try:
            denied = subprocess.run([CLI, "clean", run], env=env, text=True, capture_output=True, timeout=5)
            assert denied.returncode and "outside run" in denied.stderr and not deletes, denied
            versions.pop("unrelated")
            subprocess.run([CLI, "clean", run], env=env, text=True, capture_output=True, check=True, timeout=5)
            assert not versions and deletes == ["batch", *keys], deletes
        finally:
            endpoint.shutdown()
            server.join()


def interrupt(command, env):
    proc = subprocess.Popen(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    time.sleep(1.5)
    proc.send_signal(signal.SIGINT)
    out, err = proc.communicate(timeout=30)
    assert proc.returncode != 0 and "cancelled" in err, err
    return json.loads(out.splitlines()[-1])


def with_objelith(test, tls=False, server_cpus=None, server_env=None):
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        listen = f"127.0.0.1:{port()}"
        endpoint = "http://" + listen
        env = dict(os.environ, AWS_ACCESS_KEY_ID="anvil", AWS_SECRET_ACCESS_KEY="objelith-secret",
                   AWS_EC2_METADATA_DISABLED="true", AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true",
                   OBJELITH_ACCESS_KEY="anvil", OBJELITH_SECRET_KEY="objelith-secret",
                   OBJELITH_KMS_SECRET=base64.b64encode(os.urandom(32)).decode(),
                   OBJELITH_LISTEN=listen, OBJELITH_CONSOLE_LISTEN=f"127.0.0.1:{port()}")
        env.pop("AWS_SESSION_TOKEN", None)
        env.update(server_env or {})
        trust_args = []
        if tls:
            ca_key, ca = work/"ca.key", work/"ca.pem"
            key, csr, cert = work/"cert.key", work/"cert.csr", work/"cert.pem"
            req = ["openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
            subprocess.run([*req, "-x509", "-days", "1", "-subj", "/CN=s3anvil-test-ca",
                            "-keyout", ca_key, "-out", ca], capture_output=True, check=True)
            subprocess.run([*req, "-new", "-subj", "/CN=localhost", "-keyout", key, "-out", csr],
                           capture_output=True, check=True)
            extensions = work/"tls.ext"
            extensions.write_text("subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\n")
            subprocess.run(["openssl", "x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key,
                            "-CAcreateserial", "-days", "1", "-extfile", extensions, "-out", cert],
                           capture_output=True, check=True)
            env.update(OBJELITH_TLS_CERT=str(cert), OBJELITH_TLS_KEY=str(key), AWS_CA_BUNDLE=str(ca))
            endpoint = "https://" + listen
            trust_args = ["--cacert", ca]
        with (work/"server.log").open("w+") as log:
            affinity = ["taskset", "-c", server_cpus] if server_cpus else []
            proc = subprocess.Popen([*affinity, SERVER, work/"disk"], cwd=work, env=env, stdout=log, stderr=log)
            try:
                for _ in range(100):
                    if proc.poll() is not None:
                        log.seek(0)
                        raise RuntimeError(log.read())
                    if subprocess.run(["curl", "-s", "-o", "/dev/null", *trust_args, endpoint]).returncode == 0:
                        break
                    time.sleep(0.1)
                return test(work, endpoint, env)
            except subprocess.CalledProcessError as e:
                raise RuntimeError(f"{e.stderr or str(e)}\n{e.stdout or ''}") from e
            finally:
                stop_server(proc)


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def exercise_iceberg(work, endpoint, env):
    env = dict(env, ICEBERG_CLIENT_ID="anvil", ICEBERG_CLIENT_SECRET="objelith-secret")
    env.pop("ICEBERG_TOKEN", None)
    auth = ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "anvil:objelith-secret"]
    if "AWS_CA_BUNDLE" in env:
        auth.extend(["--cacert", env["AWS_CA_BUNDLE"]])
    bucket = f"{endpoint}/warehouse"
    subprocess.run(["curl", "-fsS", *auth, "-X", "PUT", bucket], check=True)
    subprocess.run(["curl", "-fsS", *auth, "-X", "PUT", "-d", "keep", bucket+"/sentinel"], check=True)

    def cli(*args, check=True, environ=env):
        return subprocess.run([CLI, *args], env=environ, text=True, capture_output=True, check=check)

    catalog = endpoint+"/_iceberg"
    prepare = ("iceberg", "prepare", "--endpoint", catalog, "--warehouse", "s3://warehouse",
               "--tables", "6", "--output", str(work/"runs"))
    denied = cli(*prepare, check=False, environ=dict(env, ICEBERG_CLIENT_SECRET="wrong"))
    assert denied.returncode and "401" in denied.stderr and not denied.stdout, denied
    run = Path(cli(*prepare).stdout.strip())
    manifest = json.loads((run/"manifest.json").read_text())
    assert manifest["iceberg"] and "objelith-secret" not in str(manifest), manifest
    for operation in ["catalog-read", "catalog-commits", "catalog-mixed"]:
        result = json.loads(cli("iceberg", operation, run, "--requests", "30",
                                "--concurrency", "1", "--trace").stdout)
        assert result["successful"] == 30 and result["failed"] == 0 and result["bytes"] > 0, result
    trace = next(run.glob(f"trace-{result['trace_id']}-*.tsv.zst"))
    rows = subprocess.check_output(["zstdcat", trace], text=True).splitlines()[1:]
    assert sum(row.split("\t")[2] == "CatalogCommits" for row in rows) == 6, rows
    agents = json.loads(cli("distributed", "catalog-read", run, "--agent", "local", "--agent", "local",
                            "--requests", "24", "--concurrency", "2").stdout)
    assert agents["successful"] == 24 and agents["failed"] == 0, agents
    wrong = cli("bench", "get", run, check=False)
    assert wrong.returncode and "dataset type" in wrong.stderr, wrong

    net = ["--cacert", env["AWS_CA_BUNDLE"]] if "AWS_CA_BUNDLE" in env else []
    token = json.loads(subprocess.check_output([
        "curl", "-fsS", *net, "-d", "grant_type=client_credentials&client_id=anvil&client_secret=objelith-secret",
        catalog+"/v1/oauth/tokens"
    ]))["access_token"]
    bearer = ["-H", "Authorization: Bearer "+token]
    namespaces = catalog+"/v1/warehouse/namespaces"
    namespace = "s3anvil_"+run.name.replace("-", "")
    table = json.loads(subprocess.check_output([
        "curl", "-fsS", *net, *bearer, namespaces+f"/{namespace}/tables/table_0000000000000000"
    ]))
    assert table["metadata"]["properties"]["s3anvil.commit"].endswith("-0"), table
    subprocess.run(["curl", "-fsS", "-o", "/dev/null", *net, *bearer, "-H", "Content-Type: application/json",
                    "-d", '{"namespace":["sentinel"],"properties":{}}', namespaces], check=True)
    token_env = dict(env, ICEBERG_TOKEN=token, ICEBERG_CLIENT_SECRET="unused")
    cli("clean", run, environ=token_env)
    cli("clean", run, environ=token_env)
    listed = json.loads(subprocess.check_output(["curl", "-fsS", *net, *bearer, namespaces]))
    assert listed["namespaces"] == [["sentinel"]], listed
    assert subprocess.check_output(["curl", "-fsS", *auth, bucket+"/sentinel"]) == b"keep"


def exercise_tls(work, endpoint, env):
    subprocess.run(["curl", "-fsS", "--cacert", env["AWS_CA_BUNDLE"], "--aws-sigv4",
                    "aws:amz:us-east-1:s3", "--user", "anvil:objelith-secret", "-X", "PUT",
                    endpoint+"/tls-bench"], check=True)
    cmd = ["bench", "put", "--bucket", "tls-bench", "--endpoint", endpoint,
           "--objects", "1", "--output", str(work/"runs")]

    untrusted_env = env.copy()
    del untrusted_env["AWS_CA_BUNDLE"]
    rejected = subprocess.run([CLI, *cmd], env=untrusted_env, capture_output=True, timeout=15)
    assert rejected.returncode != 0, rejected.stdout
    result = subprocess.run([CLI, *cmd], env=env, text=True, capture_output=True, check=True)
    run = Path(result.stdout.splitlines()[0])
    for command in [("test", run), ("bench", "list", run), ("clean", run)]:
        subprocess.run([CLI, *command], env=env, capture_output=True, check=True)

    customer_key = base64.b64encode(os.urandom(32)).decode()
    customer_env = dict(env, S3ANVIL_SSE_CUSTOMER_KEY=customer_key)

    def cli(*args, environment=customer_env):
        return subprocess.run([CLI, *args], env=environment, text=True, capture_output=True, timeout=30)

    for operation, size in (("put", 4096), ("multipart-put", 8388609)):
        encrypted = cli("bench", operation, *cmd[2:], "--size", str(size), "--sse-c")
        assert encrypted.returncode == 0, (encrypted.stdout, encrypted.stderr)
        run = Path(encrypted.stdout.splitlines()[0])
        assert customer_key not in (run/"manifest.json").read_text()
        for args in [("test", run), ("bench", "stat", run),
                     ("bench", "range", run, "--byte-range", "10-19")]:
            read = cli(*args)
            assert read.returncode == 0 and json.loads(read.stdout)["successful"] == 1, read
        if operation == "put":
            copied = cli("bench", "copy", run)
            assert copied.returncode == 0, copied
        else:
            parts = cli("bench", "multipart", run, "--requests", "2")
            assert parts.returncode == 0 and json.loads(parts.stdout)["bytes"] == size, parts
        wrong_key = base64.b64encode(os.urandom(32)).decode()
        denied = cli("test", run, environment=dict(env, S3ANVIL_SSE_CUSTOMER_KEY=wrong_key))
        assert denied.returncode and json.loads(denied.stdout)["failed"] == 1, denied
        assert customer_key not in denied.stderr and wrong_key not in denied.stderr
        assert cli("clean", run, environment=env).returncode == 0

    required = dict(env, AWS_REQUEST_CHECKSUM_CALCULATION="when_required")
    for checksum in (None, "crc32c", "crc64nvme", "sha1", "sha256"):
        options = ["--checksum", checksum] if checksum else []
        size = 8 * 1024**2 + 3
        uploaded = cli("bench", "multipart-put", *cmd[2:], "--size", str(size), *options, environment=required)
        assert uploaded.returncode == 0, (uploaded.stdout, uploaded.stderr)
        run = Path(uploaded.stdout.splitlines()[0])
        verified = cli("test", run, environment=required)
        assert verified.returncode == 0 and json.loads(verified.stdout)["bytes"] == size, verified
        assert cli("clean", run, environment=required).returncode == 0

    verify_tls_part_signing(work, env)


def verify_tls_part_signing(work, env):
    parts = []

    class Upload(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            response = (b"<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>"
                        if "uploads" in parse_qs(urlsplit(self.path).query, keep_blank_values=True) else
                        b'<CompleteMultipartUploadResult><ETag>"finished"</ETag></CompleteMultipartUploadResult>')
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

        def do_PUT(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            checksum = base64.b64encode(zlib.crc32(data).to_bytes(4, "big")).decode()
            parts.append((len(data), self.headers.get("Content-Encoding"), self.headers.get("x-amz-trailer"),
                          self.headers.get("x-amz-content-sha256") == hashlib.sha256(data).hexdigest(),
                          self.headers.get("x-amz-checksum-crc32") == checksum))
            self.send_response(200)
            self.send_header("ETag", '"part"')
            self.send_header("x-amz-checksum-crc32", checksum)
            self.send_header("Content-Length", "0")
            self.end_headers()

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(work/"cert.pem", work/"cert.key")
    with HTTPServer(("127.0.0.1", 0), Upload) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            endpoint = f"https://127.0.0.1:{server.server_port}"
            command = [CLI, "bench", "multipart-put", "--bucket", "tls-bench", "--endpoint", endpoint,
                       "--objects", "1", "--size", str(8 * 1024**2 + 1), "--output", work/"signature-runs"]
            subprocess.run(command, env=dict(env, AWS_REQUEST_CHECKSUM_CALCULATION="when_supported"),
                           capture_output=True, check=True, timeout=30)
            assert parts == [(8 * 1024**2, None, None, True, True), (1, None, None, True, True)], parts
        finally:
            server.shutdown()
            thread.join()


def exercise_cluster():
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        work = Path(tmp)
        for _ in range(20):
            s3_port = port()
            try:
                with ExitStack() as reserve:
                    for offset in range(3):
                        sock = reserve.enter_context(socket.socket())
                        sock.bind(("127.0.0.1", s3_port+offset))
                break
            except OSError:
                continue
        else:
            raise RuntimeError("could not reserve three consecutive loopback ports")
        listeners = [f"127.0.0.1:{s3_port+offset}" for offset in range(3)]
        endpoints = [f"http://{address}" for address in listeners]
        disks = [f"{endpoint}{work}/node{node}/disk{disk}" for node, endpoint in enumerate(endpoints)
                 for disk in range(2)]
        env = dict(os.environ, AWS_ACCESS_KEY_ID="anvil", AWS_SECRET_ACCESS_KEY="objelith-secret",
                   AWS_EC2_METADATA_DISABLED="true", AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true",
                   OBJELITH_ACCESS_KEY="anvil", OBJELITH_SECRET_KEY="objelith-secret")
        env.pop("AWS_SESSION_TOKEN", None)
        for node, listener in enumerate(listeners):
            log = stack.enter_context((work/f"node{node}.log").open("w+"))
            proc = subprocess.Popen([SERVER, *disks], cwd=work, stdout=log, stderr=log,
                                    env=dict(env, OBJELITH_LISTEN=listener,
                                             OBJELITH_CONSOLE_LISTEN=f"127.0.0.1:{port()}"))
            stack.callback(stop_server, proc)

        for _ in range(100):
            if any(b"objelith_leader 1" in subprocess.run(["curl", "-s", "--max-time", "1",
                   endpoint+"/_metrics"], capture_output=True).stdout for endpoint in endpoints):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("no Objelith leader\n" + "\n".join(f.read_text() for f in work.glob("node*.log")))

        subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                        "anvil:objelith-secret", "-X", "PUT", endpoints[0]+"/cluster-test"], check=True)

        def cli(*command):
            return subprocess.check_output([CLI, *command], env=env, text=True, timeout=30)

        endpoint_file = work/"endpoints"
        endpoint_file.write_text(f"http://127.0.0.1:{{{s3_port}...{s3_port+1}}}\n{endpoints[2]}\n")
        run = Path(cli("bench", "put", "--bucket", "cluster-test", "--endpoint", f"file:{endpoint_file}",
                       "--observe-endpoint", endpoints[1], "--objects", "9", "--output",
                       str(work/"runs")).splitlines()[0])
        endpoint_file.unlink()
        manifest = json.loads((run/"manifest.json").read_text())
        assert [manifest["endpoint"], *manifest["peer_endpoints"]] == endpoints, manifest

        def request_counts(api, method):
            prefix = f'objelith_requests_total{{api="{api}",method="{method}",code="200"}} '
            counters = {}
            for endpoint in endpoints:
                output = subprocess.check_output(["curl", "-fsS", endpoint+"/_metrics"], text=True)
                counters[endpoint] = next((int(line.removeprefix(prefix)) for line in output.splitlines()
                                           if line.startswith(prefix)), 0)
            return counters

        commands = [
            ("bench", "get", run, "--trace"),
            ("distributed", "get", run, "--agent", "local", "--agent", "local", "--concurrency", "4"),
            ("bench", "get", run, "--endpoint-select", "least-in-flight", "--concurrency", "6"),
            ("bench", "get", run, "--endpoint-select", "weighed", "--concurrency", "1"),
        ]
        for command in commands:
            before = request_counts("GetObject", "GET")
            measured = json.loads(cli(*command, "--requests", "27"))
            after = request_counts("GetObject", "GET")
            assert measured["successful"] == 27 and measured["failed"] == 0, measured
            assert set(measured["endpoints"]) == set(endpoints), measured
            for endpoint, counts in measured["endpoints"].items():
                assert after[endpoint] - before[endpoint] == counts["successful"] > 0, measured
                if "least-in-flight" not in command:
                    assert counts == {"successful": 9, "failed": 0, "bytes": 9*4096}, measured
            if "--trace" in command:
                for file in run.glob(f"trace-{measured['trace_id']}-*.tsv.zst"):
                    records = subprocess.check_output(["zstdcat", file], text=True).splitlines()[1:]
                    for row in records:
                        fields = row.split("\t")
                        assert fields[-1] == endpoints[int(fields[0]) % 3], row

        writes_before = request_counts("PutObject", "PUT")
        result = json.loads(cli("bench", "atomic", run, "--requests", "27"))
        assert result["successful"] == 27 and result["failed"] == 0, result
        writes_after = request_counts("PutObject", "PUT")
        assert all(writes_after[node] - writes_before[node] == 18 for node in endpoints), result
        race = json.loads(cli("bench", "atomic", run, "--atomic-overlap", "--atomic-rounds", "3", "--requests", "9"))
        assert race["successful"] == 9 and race["failed"] == 0, race
        writes_raced = request_counts("PutObject", "PUT")
        assert all(writes_raced[node] - writes_after[node] == 21 for node in endpoints), race
        counts = []
        for _ in range(2):
            new, summary = cli("atomic-pool", run, "--keys", "2", "--rounds", "5", "--concurrency", "8",
                               "--seed", "42").splitlines()
            pool = Path(new)
            report = json.loads(summary)
            assert report == json.loads((pool/"atomic-pool"/"summary.json").read_text())
            assert pool != run and report["verified"] and report["cleaned"] and report["endpoints"] == 3, report
            assert set(report["scheduled"]) == {"get", "put", "stat"} and sum(report["scheduled"].values()) == 40
            counts.append(report["scheduled"])
        assert counts[0] == counts[1]
        before = sum(request_counts("PutObject", "PUT").values())
        new, summary = cli("atomic-pool", run, "--keys", "2", "--rounds", "5", "--concurrency", "8",
                           "--seed", "42", "--list-weight", "10").splitlines()
        report = json.loads(summary)
        scheduled = report["scheduled"]
        assert report["verified"] and report["cleaned"] and report["list_weight"] == 10, report
        assert scheduled["list"] > 0 and sum(scheduled.values()) == 40, report
        writes = sum(request_counts("PutObject", "PUT").values()) - before
        assert writes == 2 + scheduled["put"] + 2 * scheduled["list"], (writes, report)
        listing = subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                           "--user", "anvil:objelith-secret", endpoints[0]+"/cluster-test"])
        assert Path(new).name.encode() not in listing
        assert json.loads(cli("bench", "get", run))["successful"] == 9
        cli("clean", run)


if __name__ == "__main__":
    with_objelith(exercise)
    with_objelith(exercise_tls, tls=True)
    with_objelith(exercise_iceberg, tls=True)
    exercise_cluster()
    print("Objelith round trips passed for unversioned, versioned, Object Lock, TLS, Iceberg and three-node clusters")
