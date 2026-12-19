import base64
import hashlib
import json
from pathlib import Path
import subprocess

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    bucket = endpoint+"/translate"
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *args])

    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "keep", bucket+"/sentinel")
    before = s3(bucket)
    path = work/"source.yml"
    default = """warp:
  api: v1
  benchmark: {{.Op}}
  remote:
    host: ['{{ .Host }}']
    tls: false
    bucket: translate
  params:
    concurrent: 2
    duration: 1s
    objects: 4
    obj:
      size: 1KiB
  advanced:
    rps-limit: 4
    host-select: roundrobin
"""

    def run(op, spec, *flags, error=None):
        path.write_text(spec)
        result = subprocess.run([CLI, "run-warp", path, "--var", "Op="+op, "--var", "Host="+endpoint[7:],
                                 "--output", work/"runs", *flags], env=env, text=True, capture_output=True, timeout=15)
        assert "private" not in result.stderr+result.stdout
        if error:
            assert result.returncode and error in result.stderr, result
        else:
            assert not result.returncode, result
            return result.stdout.splitlines()

    preview = json.loads(run("get", default, "--preview")[0])
    keep = default.replace("    obj:", "    no-clear: true\n    obj:") + "  io: {md5: true, no-prefix: false}\n"
    configured = json.loads(run("get", keep, "--preview")[0])
    assert not configured["cleanup"] and configured["worker_prefixes"] == 2 and configured["checksum"] == "md5"
    prefixed = keep.replace("md5: true", "prefix: logs/daily/")
    run("get", prefixed.replace("logs/daily/", "../outside/"), error="safe relative path")
    run("get", prefixed.replace("logs/daily/", "/absolute"), error="safe relative path")
    run("get", keep.replace("md5: true", "md5: true, checksum: SHA256"), "--preview", error="choose md5")
    for algorithm in ("CRC32-FO", "CRC32C-FO", "MD5", "MD5CS", "SHA512", "XXH64", "XXH3", "XXH128"):
        resolved = json.loads(run("get", default+f"  io: {{checksum: {algorithm}}}\n", "--preview")[0])
        assert resolved["checksum"] == algorithm.lower()
    assert preview["endpoints"] == [endpoint] and preview["cleanup"]
    assert preview["bounds"]["requests"] == 8 and preview["bounds"]["payload_bytes"] == 8192
    run("get", default, "--max-requests", "7", error="exceeds")
    for field in ("secret-key: private", "unsupported: true", "tls: true"):
        run("get", default.replace("    tls:", "    "+field+"\n    tls:"), error="unsupported")
    run("get", default.replace(".Op", ".Missing"), error="missing Warp")
    run("get", default.replace("1KiB", "1QQ"), error="unknown Warp unit")
    for spec, error in [("1KiB,32B", "invalid Warp size interval"), ("10:0,32:0", "positive"),
                        ("42:1,42:2", "repeated size"), ("32:-1", "invalid size weight")]:
        run("get", default.replace("1KiB", spec), error=error)
    interval = default.replace("1KiB", "128B,1KiB")
    fixed = json.loads(run("get", interval, "--preview")[0])
    assert fixed["min_object_bytes"] == fixed["max_object_bytes"] == 1024
    weighted = default.replace("1KiB", "128:0,256:1,512:0,1024:3")
    bounds = json.loads(run("get", weighted, "--preview")[0])
    assert bounds["min_object_bytes"] == 128 and bounds["max_object_bytes"] == 1023
    assert bounds["bounds"]["payload_bytes"] == 8 * 1023
    run("get", weighted.replace("    obj:", "    range-size: 4B\n    obj:"), error="range-size")
    run("get", default+"  advanced: {sndbuf: 65536}\n", error="unsupported")
    for sample in sorted((Path(__file__).parent/"warp_samples").glob("*.yml")):
        spec = sample.read_text().replace("'play.min.io'", "'{{ .Host }}'").replace("tls: true", "tls: false")
        live = ["--live-keys", "2000"] if sample.stem == "mixed" else []
        resolved = json.loads(run(sample.stem, spec, *live, "--preview")[0])
        assert resolved["buckets"] == ["warp-benchmark-bucket"] and resolved["cleanup"], sample
    run("get", default+"  io: {checksum: UNKNOWN}\n", error="unsupported Warp checksum")
    run("get", default+"  io: {storage-class: GLACIER}\n", error="requires put")
    run("get", default.replace("    obj:", "    range-size: 1KiB\n    obj:"), error="range-size")
    run("stat", default.replace("    obj:", "    range: true\n    obj:"), error="require get")
    existing = default.replace("    obj:\n      size: 1KiB", "    list-existing: true") + "  io: {prefix: corpus/}\n"
    flat = existing.replace("    list-existing:", "    list-flat: true\n    list-existing:")
    offline = flat.replace("{{ .Host }}", "127.0.0.1:1")
    preview = json.loads(run("get", offline, "--preview", "--max-objects", "0")[0])
    assert preview["discovery"]["flat"] and preview["prefix"] == "corpus/" and not preview["cleanup"]
    assert preview["max_object_bytes"] is None and preview["bounds"]["payload_bytes"] is None
    assert preview["bounds"]["requests"] == 4 and len(preview["stages"]) == 1
    run("get", offline, "--preview", "--max-bytes", "4096", error="cannot prove")
    run("delete", existing, error="read-only")
    run("get", flat.replace("list-existing: true", "list-existing: false"), error="list-flat requires")
    run("get", existing.replace("corpus/", "secret-key=private"), "--preview", error="invalid Warp prefix")
    run("get", existing, error="prefix contains no objects")
    assert not (work/"runs").exists()
    target = Path(run("get", prefixed)[0])
    for i in range(4):
        assert len(s3(f"{bucket}/s3anvil/{target.name}/{i % 2:04x}/logs/daily/{i:016d}")) == 1024
    subprocess.run([CLI, "clean", target], env=env, check=True, capture_output=True)
    assert s3(bucket) == before
    for spec in (weighted, interval):
        kept = spec.replace("    obj:", "    keep-data: true\n    obj:\n      rand-size: true")
        lines = run("get", kept.replace("objects: 4", "objects: 24"))
        target = Path(lines[0])
        lengths = [len(s3(f"{bucket}/s3anvil/{target.name}/{i:016x}")) for i in range(24)]
        if spec == weighted:
            assert all(128 <= n < 256 or 512 <= n < 1024 for n in lengths), lengths
            assert min(lengths) < 256 and max(lengths) >= 512, lengths
        else:
            assert 128 < min(lengths) < max(lengths) <= 1024, lengths
        subprocess.run([CLI, "test", target], env=env, check=True, capture_output=True)
        subprocess.run([CLI, "clean", target], env=env, check=True, capture_output=True)
        assert s3(bucket) == before
    mixed = default.replace("    objects:", "    distribution: {get: 1.0, put: 1, delete: 1, stat: 1}\n    objects:")
    one = default.replace("    objects: 4\n", "")
    archive = json.loads(run("put", one+"  io: {storage-class: DEEP_ARCHIVE}\n", "--preview")[0])
    assert archive["archive_class"] == "deep-archive"
    auto = default.replace("    obj:", "    autoterm: {enabled: true, dur: 7s, pct: 2.5}\n    obj:")
    stage = json.loads(run("get", auto, "--preview")[0])["stages"][-1]["groups"][0]
    assert stage["autoterm"] and stage["autoterm_window_s"] == 7 and stage["autoterm_tolerance"] == 2.5
    ranged = default.replace("    obj:", "    range-size: 32B\n    obj:")
    lines = run("get", ranged)
    assert json.loads(lines[-1])["bytes"] == 128
    random = default.replace("    obj:", "    keep-data: true\n    range: true\n    obj:\n      rand-size: true")
    lines = run("get", random+"  io: {checksum: SHA256}\n")
    target = Path(lines[0])
    manifest = json.loads((target/"manifest.json").read_text())
    assert manifest["version"] == 6 and manifest["random_size"] and manifest["checksum"] == "sha256"
    assert 0 < json.loads(lines[-1])["bytes"] < 4096
    lengths = []
    for i in range(4):
        key = f"{bucket}/s3anvil/{target.name}/{i:016x}"
        payload = s3(key)
        headers = s3("-I", "-H", "x-amz-checksum-mode: ENABLED", key)
        assert b"x-amz-checksum-sha256: " + base64.b64encode(hashlib.sha256(payload).digest()) in headers
        lengths.append(len(payload))
    assert 1 <= min(lengths) < max(lengths) <= 1024
    subprocess.run([CLI, "test", target], env=env, check=True, capture_output=True)
    subprocess.run([CLI, "clean", target], env=env, check=True)
    assert s3(bucket) == before
    for op, spec, args, expected in [
            ("get", default, [], 4), ("stat", default, [], 4), ("put", one, [], 4),
            ("delete", default.replace("duration: 1s", "batch: 2"), [], 2),
            ("delete", default.replace("duration: 1s", "duration: 60s\n    batch: 2"), [], 2),
            ("list", default.replace("    obj:", "    max-keys: 2\n    obj:"), [], 4),
            ("mixed", mixed, ["--live-keys", "10"], 4),
            ("multipart", one.replace("size: 1KiB", "parts: 2\n      part-size: 5MiB"), [], 4)]:
        lines = run(op, spec, *args)
        assert Path(lines[0]).exists() and json.loads(lines[-1])["successful"] == expected, lines
        assert s3(bucket) == before
    versions = default.replace("size: 1KiB", "size: 1KiB\n      versions: 2")
    run("get", versions.replace("    obj:", "    range: true\n    obj:"), error="without versions")
    run("put", versions.replace("    objects: 4\n", ""), error="obj.versions")
    run("get", versions, error="enabled versioned bucket")
    run("list", versions, error="versioning")
    assert s3(bucket) == before
    s3("-X", "PUT", "-d", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>", bucket+"?versioning")
    for op in ("get", "stat", "list"):
        lines = run(op, versions)
        assert json.loads(lines[-1])["successful"] == 4, lines
        assert b"s3anvil" not in s3(bucket+"?versions")
    kept = versions.replace("    obj:", "    keep-data: true\n    obj:")
    target = Path(run("get", kept)[0])
    listing = s3(bucket+"?versions").decode()
    assert listing.count(".versions-") == 2 * 4, listing
    subprocess.run([CLI, "clean", target], env=env, check=True)
    assert b"s3anvil" not in s3(bucket+"?versions")
    lines = run("versioned", mixed)
    assert json.loads(lines[-1])["successful"] == 4 and b"s3anvil" not in s3(bucket+"?versions")
    for key, body in [("a", ""), ("b", "first"), ("b", "second"), ("b", "latest!"), ("sub/c", "nested")]:
        s3("-X", "PUT", "-d", body, bucket+"/corpus/"+key)
    original = s3(bucket+"?versions")
    run("get", flat, "--max-bytes", "27", error="exceeds")
    for op, spec, names in [
            ("get", flat, ["b"]),
            ("stat", existing.replace("objects: 4", "objects: 0"), ["b", "sub/c"]),
            ("get", existing.replace("objects: 4", "objects: 1"), ["b"]),
            ("get", flat.replace("    list-flat:", "    range: true\n    list-flat:"), ["b"]),
            ("get", flat.replace("    list-flat:", "    obj: {versions: 2}\n    list-flat:"), ["b", "b"])]:
        lines = run(op, spec, "--max-objects", "0")
        catalog = json.loads((Path(lines[0])/"manifest.json").read_text())["existing_objects"]
        assert [o["key"] for o in catalog] == ["corpus/"+name for name in names], catalog
        if names == ["b", "b"]:
            assert {o["size"] for o in catalog} == {6, 7} and len({o["version_id"] for o in catalog}) == 2
        assert json.loads(lines[-1])["successful"] == 4 and s3(bucket+"?versions") == original


if __name__ == "__main__":
    with_objelith(exercise)
