import os
from pathlib import Path
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]


def main():
    target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target")
    target.mkdir(parents=True, exist_ok=True)
    iceberg_python = os.environ.get("ICEBERG_PYTHON", sys.executable)
    env = dict(os.environ, S3ANVIL_BIN=str(target / "release" / "s3anvil"),
               CARGO_TARGET_DIR=str(target))
    for key in ("OBJELITH_BIN", "HSBENCH_BIN", "SILO_BIN", "MCLI_BIN", "ICEBERG_REFERENCE_JAR", "COSBENCH_REFERENCE_CLI"):
        if key in env:
            env[key] = str(Path(env[key]).resolve())

    def run(*command):
        subprocess.run(command, cwd=ROOT, env=env, check=True)

    run(iceberg_python, "-c", "import pyiceberg, pyarrow")
    run("cargo", "fmt", "--check")
    run("cargo", "clippy", "--locked", "--all-targets", "--", "-D", "warnings")
    run("cargo", "test", "--locked")
    run("cargo", "build", "--release", "--locked")
    with tempfile.TemporaryDirectory(prefix="release-", dir=target) as scratch:
        env["TMPDIR"] = scratch
        for fixture in ("netbench", "cycles", "objelith", "live", "assignment", "ycsb", "versions", "resilience", "scheduled", "trace", "replay", "checksums", "connections", "multipart", "warp_yaml", "preview", "warp_compare", "web_identity", "silo", "restore", "tier_restore", "report", "iceberg_rest",
                        "directory_bucket", "full_disk", "cosbench", "cosbench_driver"):
            run(sys.executable, f"tests/{fixture}.py")
        run(iceberg_python, "tests/iceberg_data.py")
        if "ICEBERG_REFERENCE_JAR" in env:
            run(sys.executable, "tests/iceberg_reference.py")
        if "MOTO_ARCHIVE_IMAGE" in env:
            run(sys.executable, "tests/moto_archive.py")
        if env.get("S3ANVIL_TEST_SSH") == "1":
            run(sys.executable, "tests/ssh_agent.py")
        if "COSBENCH_REFERENCE_CLI" in env:
            run(sys.executable, "tests/cosbench_control.py")
            if "ICEBERG_JAVA" in env:
                run(sys.executable, "tests/cosbench_java.py")
    print("Release verification passed")


if __name__ == "__main__":
    main()
