import json
from pathlib import Path
import subprocess

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    bucket = endpoint+"/records"
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                                        "anvil:objelith-secret", *args])

    def cli(*args):
        result = subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=30)
        assert not result.returncode, result
        return result.stdout.splitlines()[0]

    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "keep", bucket+"/sentinel")
    target = Path(cli("bench", "put", "--bucket", "records", "--objects", "20", "--size", "1000",
                      "--output", work/"runs", "--endpoint", endpoint))
    for profile, expected, records in [
            ("a", {"get": 10, "update": 10}, 30),
            ("b", {"get": 19, "update": 1}, 21),
            ("c", {"get": 20}, 20),
            ("d", {"get": 19, "put": 1}, 20),
            ("e", {"scan": 19, "put": 1}, None),
            ("f", {"get": 10, "read-modify-write": 10}, 40)]:
        flags = ["--live-keys", "21"] if profile in ("d", "e") else []
        report = json.loads(cli("bench", "mixed", target, "--ycsb", profile, "--requests", "20", "--concurrency", "2", *flags))
        counts = {op: stats["successful"] for op, stats in report["by_op"].items()}
        assert counts == expected, counts
        if records:
            assert report["bytes"] == records*1000
        else:
            assert 20000 <= report["bytes"] <= 400000 and report["bytes"] % 1000 == 0
    distributed = json.loads(cli("distributed", "mixed", target, "--agent", "local", "--agent", "local",
                                 "--ycsb", "e", "--live-keys", "22", "--requests", "40", "--concurrency", "4"))
    assert distributed["by_op"]["scan"]["successful"] == 38 and distributed["by_op"]["put"]["successful"] == 2
    for flags in (["--ycsb", "d"], ["--ycsb", "a", "--live-keys", "100"], ["--ycsb", "c", "--mix", "get=1"],
                  ["--ycsb", "f", "--size-only"]):
        invalid = subprocess.run([CLI, "bench", "mixed", target, *flags], env=env, capture_output=True, timeout=5)
        assert invalid.returncode
    assert json.loads(cli("test", target))["successful"] == 20
    subprocess.run([CLI, "clean", target], env=env, check=True)
    assert s3(bucket+"/sentinel") == b"keep" and target.name.encode() not in s3(bucket)


if __name__ == "__main__":
    with_objelith(exercise)
