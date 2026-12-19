import json
import os
from pathlib import Path
import subprocess
import time

from objelith import CLI, with_objelith
from silo import with_silo

MCLI = Path(os.environ.get("MCLI_BIN", "/var/tmp/oss-tools/mcx/mcli")).resolve()


def exercise(work, endpoint, _):
    cold = endpoint + "/cold"
    remote_auth = ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "anvil:objelith-secret"]
    subprocess.run(["curl", "-fsS", *remote_auth, "-X", "PUT", cold], check=True)

    def tiered(silo_work, silo_endpoint, env):
        def mcli(*args):
            return subprocess.check_output([MCLI, "--config-dir", work/"mcli", *args], text=True, timeout=10)

        def anvil(*args):
            return subprocess.check_output([CLI, *args], env=env, text=True, timeout=15)

        mcli("alias", "set", "local", silo_endpoint, "s3anvil-test", "sample-test-secret")
        mcli("mb", "local/source")
        mcli("ilm", "tier", "add", "minio", "local", "TESTCOLD", "--endpoint", endpoint,
             "--access-key", "anvil", "--secret-key", "objelith-secret", "--bucket", "cold")
        mcli("ilm", "rule", "add", "--transition-days", "0", "--transition-tier", "TESTCOLD", "local/source")
        run = Path(anvil("bench", "put", "--endpoint", silo_endpoint, "--bucket", "source", "--objects", "1",
                         "--output", silo_work/"runs").splitlines()[0])
        key = f"{silo_endpoint}/source/s3anvil/{run.name}/0000000000000000"
        silo_auth = ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "s3anvil-test:sample-test-secret"]

        def await_header(expected):
            deadline = time.monotonic() + 60
            head = b""
            while time.monotonic() < deadline:
                head = subprocess.check_output(["curl", "-fsSI", "--max-time", "3", *silo_auth, key])
                if expected in head.lower():
                    return
                time.sleep(0.5)
            raise AssertionError(f"missing header {expected!r}: {head!r}")

        await_header(b"x-amz-storage-class: testcold")
        remote_listing = subprocess.check_output(["curl", "-fsS", *remote_auth, cold+"?list-type=2"])
        assert b"<Key>" in remote_listing, remote_listing
        result = json.loads(anvil("bench", "restore", run, "--restore-days", "1", "--restore-wait", "15"))
        assert result["successful"] == 1 and result["failed"] == 0, result
        await_header(b'x-amz-restore: ongoing-request="false"')
        assert json.loads(anvil("test", run))["bytes"] == 4096
        anvil("clean", run)

    with_silo(tiered)


if __name__ == "__main__":
    os.environ["MINIO_SCANNER_SPEED"] = "fastest"
    with_objelith(exercise)
    print("Silo restored a lifecycle-transitioned object from the Objelith tier")
