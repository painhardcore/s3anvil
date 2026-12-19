import csv
import json
from pathlib import Path
import subprocess

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    bucket = endpoint+"/shared"
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    def cli(*args):
        result = subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=30)
        assert not result.returncode, result
        return result.stdout.splitlines()[0]

    s3("-X", "PUT", bucket)
    size = 5242880
    run = Path(cli("bench", "multipart-put", "--bucket", "shared", "--endpoint", endpoint,
                   "--objects", "1", "--size", str(size+37), "--part-size", str(size),
                   "--part-concurrency", "2", "--output", work/"runs", "--seed", "42", "--checksum", "sha256"))
    upload, = run.glob("MultipartPut-*.json")
    measured = json.loads(cli("analyze", upload))
    assert measured["upload_parts"]["successful"] == 2 and measured["successful"] == 1
    assert 0 < measured["upload_parts"]["p99_us"] <= measured["p99_us"]
    key = f"{bucket}/s3anvil/{run.name}/0000000000000000"
    whole = s3(key)
    parts = [s3(key+f"?partNumber={i}") for i in [1, 2]]
    assert list(map(len, parts)) == [size, 37] and b"".join(parts) == whole

    def read(*command):
        result = json.loads(cli(*command, "--trace", "--ttfb", "--requests", "12",
                                "--random-parts", "--concurrency", "4"))
        assert result["ttfb"]["samples"] == result["successful"] == 12
        selected = {}
        for file in run.glob(f"trace-{result['trace_id']}-*.tsv.zst"):
            data = subprocess.check_output(["zstd", "-qdc", file], text=True)
            for row in csv.DictReader(data.splitlines(), delimiter="\t"):
                part = int(row["part_number"])
                assert row["key_index"] == "0" and int(row["bytes"]) == len(parts[part-1])
                assert 0 <= int(row["ttfb_us"]) <= int(row["latency_us"])
                selected[int(row["index"])] = part
        assert set(selected.values()) == {1, 2} and sorted(selected) == list(range(12))
        return selected

    expected = read("bench", "multipart", run)
    assert read("distributed", "multipart", run, "--agent", "local", "--agent", "local") == expected
    shared = ["shared-upload", run, "--size", str(size*2+37), "--agent", "local", "--agent"]
    bad = subprocess.run([CLI, *shared[:3], "1", *shared[4:], "local"], env=env, capture_output=True)
    assert bad.returncode and not bad.stdout
    joined = Path(cli(*shared, "local", "--part-concurrency", "2"))
    assert joined != run
    report = json.loads((joined/"shared-upload"/"summary.json").read_text())
    assert report["verified_bytes"] == size*2+37 and report["parts"] == 3
    assert [a["part_numbers"] for a in report["agents"]] == [[1, 3], [2]]
    assert [len(a["part_latencies_us"]) for a in report["agents"]] == [2, 1]
    uploaded = key.replace(run.name, joined.name)
    pieces = [s3(uploaded+f"?partNumber={i}") for i in [1, 2, 3]]
    assert list(map(len, pieces)) == [size, size, 37] and b"".join(pieces) == s3(uploaded)
    assert pieces[0] == parts[0] and pieces[1][:37] == parts[1]
    cli("distributed", "multipart", joined, "--agent", "local", "--agent", "local",
        "--concurrency", "2", "--requests", "6")
    subprocess.run([CLI, "clean", joined], env=env, check=True)

    ssh = work/"ssh"
    ssh.write_text("""#!/usr/bin/env python3
import json
import os
import subprocess
import time
job = json.load(open(0))
if os.environ["FAULT"] == "timeout":
    time.sleep(20)
if os.environ["FAULT"] == "lost":
    raise SystemExit(1)
response = json.loads(subprocess.check_output([os.environ["TEST_CLI"], "upload-agent"], input=json.dumps(job).encode()))
response["parts"][0]["number"] = 1
print(json.dumps(response))
""")
    ssh.chmod(0o755)
    for fault, reason in [("lost", "upload agent failed"), ("duplicate", "invalid multipart receipts"),
                          ("timeout", "upload agents timed out")]:
        result = subprocess.run([CLI, *shared, "fault", "--timeout-s", "1" if fault == "timeout" else "15"], capture_output=True, timeout=30, text=True,
                                env=dict(env, PATH=f"{work}:{env['PATH']}", FAULT=fault, TEST_CLI=str(CLI)))
        assert result.returncode and reason in result.stderr, result
        failed = Path(result.stdout.splitlines()[0])
        report = json.loads((failed/"shared-upload"/"summary.json").read_text())
        assert report["aborted"] and report["cleaned"] and reason in report["failure"]
        assert failed.name.encode() not in s3(bucket) + s3(bucket+"?uploads")
    assert s3(key) == whole
    dataset = Path(cli("bench", "multipart-put", "--bucket", "shared", "--endpoint", endpoint,
                       "--objects", "2", "--size", str(size+37), "--part-size", str(size),
                       "--output", work/"runs"))
    for _ in range(2):
        report = json.loads(cli("distributed", "multipart-put", dataset, "--agent", "local", "--agent", "local",
                                "--concurrency", "2", "--part-concurrency", "2"))
        assert report["successful"] == 2 and report["upload_parts"]["successful"] == 4
    first, second = dataset.glob("distributed-MultipartPut-*.json")
    comparison = json.loads(cli("compare", first, second))
    assert comparison["upload_parts"]["baseline_samples"] == comparison["upload_parts"]["candidate_samples"] == 4
    merged = json.loads(cli("merge", first, second))
    assert merged["successful"] == 4 and merged["upload_parts"]["successful"] == 8
    legacy = json.loads(first.read_text())
    legacy.pop("upload_parts")
    old = work/"legacy.json"
    old.write_text(json.dumps(legacy))
    assert "upload_parts" not in json.loads(cli("merge", old, second))
    merged["upload_parts"]["successful"] += 1
    invalid = work/"bad.json"
    invalid.write_text(json.dumps(merged))
    result = subprocess.run([CLI, "analyze", invalid], env=env, text=True, capture_output=True, timeout=5)
    assert result.returncode and "part histogram count" in result.stderr, result
    subprocess.run([CLI, "clean", dataset], env=env, check=True)
    subprocess.run([CLI, "clean", run], env=env, check=True)
    assert run.name.encode() not in s3(bucket) + s3(bucket+"?uploads")


if __name__ == "__main__":
    with_objelith(exercise)
