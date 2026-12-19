import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import zipfile

from objelith import CLI, port, stop_server

SERVER = Path(os.environ.get("SILO_BIN", "/var/tmp/oss-tools/silo/server/silo")).resolve()


def exercise(work, endpoint, env):
    def s3(*args):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "s3anvil-test:sample-test-secret", *args])

    def cli(*args):
        return subprocess.check_output([CLI, *args], env=env, text=True, timeout=30)

    bucket = endpoint+"/zip-bench"
    s3("-X", "PUT", bucket)
    s3("-X", "PUT", "-d", "keep", bucket+"/sentinel")
    run = Path(cli("bench", "zip-prepare", "--endpoint", endpoint, "--bucket", "zip-bench",
                   "--objects", "6", "--size", "128", "--output", work/"runs").strip())
    key = f"{bucket}/s3anvil/{run.name}/archive.zip"
    with zipfile.ZipFile(io.BytesIO(s3(key))) as archive:
        assert archive.namelist() == [f"{i:016x}" for i in range(6)]
        assert s3("-H", "x-minio-extract: true", key+"/0000000000000001") == archive.read("0000000000000001")
    for command in [("test", run), ("distributed", "zip-get", run, "--agent", "local", "--agent", "local")]:
        result = json.loads(cli(*command))
        assert result["op"] == "zip-get" and result["successful"] == 6 and result["bytes"] == 768, result
    profile = work/"profile.zip"
    cli("profile", run, "--type", "cpu", "--duration", "1", "--output", profile)
    with zipfile.ZipFile(profile) as archive:
        assert any("cpu" in name for name in archive.namelist()), archive.namelist()
    cli("clean", run)
    assert run.name.encode() not in s3(bucket+"?list-type=2")
    assert s3(bucket+"/sentinel") == b"keep"
    yaml = work/"zip.yaml"
    yaml.write_text(f"""warp:
  api: v1
  benchmark: zip
  remote:
    host: ['{endpoint[7:]}']
    tls: false
    bucket: zip-bench
  params:
    files: 6
    concurrent: 2
    duration: 1s
    obj: {{size: 128B}}
  advanced: {{rps-limit: 4}}
""")
    command = ["run-warp", yaml, "--output", work/"runs"]
    preview = json.loads(cli(*command, "--preview"))
    assert preview["bounds"]["requests"] == 5 and preview["bounds"]["object_writes"] == 1
    assert preview["stages"][0]["stage"] == "zip-prepare"
    output = cli(*command, "--max-requests", "5").splitlines()
    result = json.loads(output[-1])
    assert result["op"] == "zip-get" and result["bytes"] == 512 and result["successful"] == 4, result
    assert Path(output[0]).name.encode() not in s3(bucket+"?list-type=2")
    for mode in ["snowball", "fanout"]:
        lines = cli("bench", mode, "--endpoint", endpoint, "--bucket", "zip-bench", "--objects", "3",
                    "--batch-size", "4", "--size", "128", "--output", work/"runs").splitlines()
        run = Path(lines[0])
        report = json.loads(lines[1])
        assert report["successful"] == 3 and report["bytes"] == 3*4*128, report
        prefix = f"{bucket}/s3anvil/{run.name}/0000000000000000"
        members = [s3(f"{prefix}/{i:04x}") for i in range(4)]
        assert all(len(member) == 128 for member in members)
        assert len(set(members)) == (4 if mode == "snowball" else 1)
        result = json.loads(cli("test", run))
        assert result["op"] == "batch-get" and result["successful"] == 3 and result["bytes"] == 3*4*128, result
        cli("clean", run)
        assert run.name.encode() not in s3(bucket+"?list-type=2")
        assert s3(bucket+"/sentinel") == b"keep"


def with_silo(test):
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        listen = f"127.0.0.1:{port()}"
        endpoint = "http://" + listen
        env = dict(os.environ, MINIO_ROOT_USER="s3anvil-test", MINIO_ROOT_PASSWORD="sample-test-secret",
                   AWS_ACCESS_KEY_ID="s3anvil-test", AWS_SECRET_ACCESS_KEY="sample-test-secret",
                   AWS_EC2_METADATA_DISABLED="true", AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true")
        env.pop("AWS_SESSION_TOKEN", None)
        with (work/"silo.log").open("w+") as log:
            server = subprocess.Popen([SERVER, "server", work/"disk", "--address", listen,
                                       "--console-address", f"127.0.0.1:{port()}"],
                                      cwd=work, env=env, stdout=log, stderr=log)
            try:
                for _ in range(100):
                    if server.poll() is not None:
                        break
                    ready = subprocess.run(["curl", "-fsS", "-o", "/dev/null", endpoint+"/minio/health/ready"],
                                           capture_output=True)
                    if ready.returncode == 0:
                        test(work, endpoint, env)
                        return
                    time.sleep(0.1)
                log.seek(0)
                raise RuntimeError(log.read())
            finally:
                stop_server(server)


if __name__ == "__main__":
    with_silo(exercise)
    print("Silo ZIP, Snowball, fan-out and server profile round trips passed")
