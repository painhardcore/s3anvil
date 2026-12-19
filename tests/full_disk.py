import json
from pathlib import Path
import subprocess
import sys

from objelith import CLI, with_objelith


def isolated(work, endpoint, env):
    runs = work/"runs"
    runs.mkdir()
    subprocess.run(["mount", "-t", "tmpfs", "-o", "size=256k", "tmpfs", runs], check=True)
    try:
        exercise(runs, endpoint, env)
    finally:
        subprocess.run(["umount", runs], check=True)


def exercise(runs, endpoint, env):
    bucket = endpoint+"/full-disk"

    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    def cli(*args):
        return subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=60)

    def fill():
        with (runs/"filler").open("wb", buffering=0) as filler:
            try:
                while filler.write(b"\0" * 4096):
                    pass
            except OSError:
                pass

    def check(*args, requests):
        before = set(runs.rglob("*"))
        result = cli(*args)
        assert result.returncode and "No space left on device" in result.stderr, result
        summary = json.loads(result.stdout.splitlines()[-1])
        assert summary["successful"] == requests and summary["failed"] == 0, summary
        assert set(runs.rglob("*")) == before, "a failed save left files behind"

    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "keep", bucket+"/sentinel")
    put = ["bench", "put", "--endpoint", endpoint, "--bucket", "full-disk", "--objects", "4", "--output", runs]
    run = Path(cli(*put).stdout.splitlines()[0])
    before = s3(bucket+"?list-type=2")

    fill()
    refused = cli(*put)
    assert refused.returncode and "No space left on device" in refused.stderr, refused
    assert s3(bucket+"?list-type=2") == before, "objects were written without a saved manifest"
    check("bench", "get", run, "--requests", "8", requests=8)
    check("distributed", "get", run, "--agent", "local", "--agent", "local", requests=4)

    traced = cli("bench", "get", run, "--trace")
    assert traced.returncode and "No space left on device" in traced.stderr, traced

    (runs/"filler").unlink()
    verified = cli("test", run)
    assert verified.returncode == 0 and json.loads(verified.stdout)["successful"] == 4, verified
    fill()
    cleaned = cli("clean", run)
    assert cleaned.returncode == 0, cleaned
    assert run.name.encode() not in s3(bucket+"?list-type=2")
    assert s3(bucket+"/sentinel") == b"keep"


if __name__ == "__main__":
    if sys.argv[1:] == ["--isolated"]:
        with_objelith(isolated)
        print("Full local disk kept results on stdout, removed partial files and allowed cleanup")
    else:
        subprocess.run(["unshare", "-Urm", sys.executable, str(Path(__file__).resolve()), "--isolated"], check=True)
