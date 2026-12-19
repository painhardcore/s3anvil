import json
from pathlib import Path
import subprocess
from urllib.parse import quote

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    bucket = endpoint + "/history"

    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    def cli(*args, check=True):
        return subprocess.run([CLI, *args], env=env, text=True, capture_output=True, check=check, timeout=15)

    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
       bucket+"?versioning")
    key = "older/key +%"
    url = bucket+"/"+quote(key)
    bodies = {}
    for value in ("first", "second-version", "third"):
        headers = s3("-D", "-", "-X", "PUT", "-d", value, url).decode().splitlines()
        version = next(h.split(": ", 1)[1] for h in headers if h.lower().startswith("x-amz-version-id:"))
        bodies[version] = value.encode()
    s3("-X", "DELETE", url)
    args = ("discover", "--endpoint", endpoint, "--bucket", "history", "--prefix", "older/",
            "--versions", "--output", work/"runs")
    path = Path(cli(*args, "--page-size", "1").stdout.strip())
    manifest_path = path/"manifest.json"
    manifest = json.loads(manifest_path.read_text())
    rows = manifest["existing_objects"]
    assert manifest["version"] == 3 and len(rows) == len(bodies) == 3
    assert {row["version_id"] for row in rows} == set(bodies)
    assert all(row["key"] == key and row["size"] == len(bodies[row["version_id"]]) for row in rows)
    partial = Path(cli(*args, "--limit", "2").stdout.strip())
    assert len(json.loads((partial/"manifest.json").read_text())["existing_objects"]) == 2
    for op, flags in [("get", ["--size-only"]), ("stat", []), ("range", ["--size-only"]),
                      ("list", ["--list-page-size", "1", "--first-object"])]:
        result = json.loads(cli("bench", op, path, *flags).stdout)
        assert result["successful"] == 3, result
    remote = cli("distributed", "get", path, "--agent", "local", "--agent", "local", "--size-only")
    assert json.loads(remote.stdout)["bytes"] == sum(map(len, bodies.values()))
    for cmd in [("clean", path), ("bench", "delete", path), ("bench", "get", path)]:
        assert cli(*cmd, check=False).returncode
    rows[0]["version_id"] = rows[1]["version_id"]
    manifest_path.write_text(json.dumps(manifest))
    assert "invalid discovered" in cli("bench", "stat", path, check=False).stderr
    s3("-X", "PUT", "-d", "nested", bucket+"/older/sub/other")
    s3("-X", "PUT", "-d", "direct", bucket+"/older/plain")
    for options, count in [(args, 4), (tuple(a for a in args if a != "--versions"), 1)]:
        flat = Path(cli(*options, "--flat").stdout.strip())
        entries = json.loads((flat/"manifest.json").read_text())["existing_objects"]
        assert len(entries) == count and all(row["key"].count("/") == 1 for row in entries), entries
    for version, value in bodies.items():
        assert s3(url+"?versionId="+quote(version, safe="")) == value

    denied = cli("bench", "retention", partial, "--retention-versions", "1", check=False)
    assert denied.returncode and "read-only" in denied.stderr, denied
    locked = endpoint + "/protected"
    s3("-X", "PUT", "-H", "x-amz-bucket-object-lock-enabled: true", locked)
    run = Path(cli("bench", "put", "--bucket", "protected", "--endpoint", endpoint, "--objects", "1",
                   "--output", work/"runs").stdout.splitlines()[0])
    url = f"{locked}/s3anvil/{run.name}/{0:016x}"
    latest = []
    for value in ("second", "third"):
        headers = s3("-D", "-", "-X", "PUT", "-d", value, url).decode().splitlines()
        latest.append(next(h.split(": ", 1)[1] for h in headers if h.lower().startswith("x-amz-version-id:")))
    s3("-X", "DELETE", url)
    s3("-X", "PUT", "-d", "other", url+".copy")
    command = ("bench", "retention", run, "--retention-versions")
    short = cli(*command, "4", check=False)
    assert short.returncode and "found 3" in (short.stdout+short.stderr), short
    assert b"GOVERNANCE" not in s3("-I", url+"?versionId="+quote(latest[0], safe=""))
    result = json.loads(cli(*command, "2").stdout)
    assert result["successful"] == 1
    for version in latest:
        assert b"GOVERNANCE" in s3(url+"?retention&versionId="+quote(version, safe=""))
    assert b"GOVERNANCE" not in s3("-I", url+".copy")
    assert cli("clean", run, check=False).returncode
    remaining = s3(locked+"?versions")
    assert all(v.encode() in remaining for v in latest) and remaining.count(b"<Version>") == 2, remaining
    cli("clean", run, "--bypass-governance")
    assert run.name.encode() not in s3(locked+"?versions")


if __name__ == "__main__":
    with_objelith(exercise)
    print("Explicit version discovery, pagination and read-only checks passed")
