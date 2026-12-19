import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.request import urlopen

from objelith import CLI, ROOT, port, with_objelith


def exercise(work, endpoint, env):
    warehouse = "reference-warehouse"
    subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                    "--user", "anvil:objelith-secret", "-X", "PUT", f"{endpoint}/{warehouse}"], check=True)
    rest_port = port()
    catalog = f"http://127.0.0.1:{rest_port}"
    temp = work/"java"
    temp.mkdir()
    properties = dict(env, CATALOG_REST_PORT=str(rest_port),
                      CATALOG_URI=f"jdbc:sqlite:{work/'catalog.db'}",
                      CATALOG_WAREHOUSE=f"s3://{warehouse}/",
                      CATALOG_IO__IMPL="org.apache.iceberg.aws.s3.S3FileIO",
                      CATALOG_S3_ENDPOINT=endpoint, CATALOG_S3_PATH__STYLE__ACCESS="true",
                      AWS_REGION="us-east-1")
    jar = Path(os.environ["ICEBERG_REFERENCE_JAR"]).resolve()
    java = os.environ.get("ICEBERG_JAVA", "java")
    provider_env = dict(env, S3ANVIL_BIN=str(CLI))
    for key in ("ICEBERG_TOKEN", "ICEBERG_CLIENT_ID", "ICEBERG_CLIENT_SECRET"):
        provider_env.pop(key, None)
    with (work/"catalog.log").open("w+") as log:
        server = subprocess.Popen([java, f"-Djava.io.tmpdir={temp}", "-cp", jar,
                                   "org.apache.iceberg.rest.RESTCatalogServer"],
                                  cwd=work, env=properties, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 20
            while server.poll() is None and time.monotonic() < deadline:
                try:
                    with urlopen(catalog+"/v1/config", timeout=1):
                        break
                except URLError:
                    time.sleep(0.1)
            else:
                log.seek(0)
                raise RuntimeError(f"Apache Iceberg reference server did not start\n{log.read()}")
            subprocess.run([sys.executable, ROOT/"tests/providers.py", "--output", work/"runs",
                            "iceberg", "--endpoint", catalog, "--warehouse", f"s3://{warehouse}/",
                            "--data-endpoint", endpoint], env=provider_env, check=True, timeout=120)
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


if __name__ == "__main__":
    if sys.argv[1:] == ["--isolated"]:
        with_objelith(exercise)
    else:
        subprocess.run(["unshare", "-Urn", "sh", "-c", 'ip link set lo up && exec "$@"', "sh",
                        sys.executable, str(Path(__file__).resolve()), "--isolated"], check=True)
