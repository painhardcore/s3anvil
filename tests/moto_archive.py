import os
from pathlib import Path
import subprocess
import sys
import tempfile

from objelith import port


def exercise(image):
    listen = port()
    endpoint = f"http://127.0.0.1:{listen}"
    container = subprocess.check_output([
        "docker", "run", "--rm", "--detach", "--network", "host", "--pull", "never",
        "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
        "--tmpfs", "/tmp:rw,size=32m", "--entrypoint", "/usr/local/bin/moto_server",
        image, "-H", "127.0.0.1", "-p", str(listen),
    ], text=True).strip()
    try:
        subprocess.run([
            "curl", "-fsS", "--retry", "5", "--retry-connrefused", "--retry-delay", "1", "--max-time", "12",
            "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "test:test", "-X", "PUT", endpoint+"/s3anvil-archive",
        ], check=True, stdout=subprocess.DEVNULL)
        env = {name: value for name, value in os.environ.items() if not name.startswith("AWS_")}
        env.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_EC2_METADATA_DISABLED="true",
                   AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true", AWS_CONFIG_FILE="/dev/null",
                   AWS_SHARED_CREDENTIALS_FILE="/dev/null")
        with tempfile.TemporaryDirectory() as output:
            provider = Path(__file__).with_name("providers.py")
            subprocess.run([sys.executable, provider, "--output", output, "archive", "--endpoint", endpoint,
                            "--bucket", "s3anvil-archive", "--wait", "10"], env=env, check=True)
    finally:
        subprocess.run(["docker", "stop", "--time", "2", container], stdout=subprocess.DEVNULL, check=True)


if __name__ == "__main__":
    exercise(os.environ["MOTO_ARCHIVE_IMAGE"])
