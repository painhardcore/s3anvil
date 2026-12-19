import argparse
from collections import Counter, defaultdict
from configparser import ConfigParser
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import urlsplit
from xml.etree import ElementTree

from objelith import SERVER, with_objelith
from web_identity import oidc_issuer


def main():
    parser = argparse.ArgumentParser(description="Run Ceph s3-tests against a disposable Objelith instance")
    parser.add_argument("suite", type=Path, help="directory containing s3tests/functional")
    parser.add_argument("--python", type=Path, required=True, help="interpreter with the suite's test dependencies")
    parser.add_argument("--output", type=Path, required=True, help="new directory for the results")
    parser.add_argument("-k", help="pytest test selection")
    parser.add_argument("-m", help="pytest marker expression")
    parser.add_argument("--web-identity", action="store_true",
                        help="serve the Ceph test realm on loopback port 8080")
    args = parser.parse_args()
    suite = args.suite.resolve()
    python = args.python.absolute()
    output = args.output.resolve()
    if not (suite/"s3tests/functional").is_dir():
        parser.error("suite directory does not contain s3tests/functional")
    output.mkdir(parents=True)
    junit = output/"results.xml"
    with SERVER.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    users = {
        "s3 alt": "alt",
        "s3 tenant": "testx$tenant",
        "iam": "iam",
        "iam root": "RGW11111111111111111",
        "iam alt root": "RGW22222222222222222",
    }
    accounts = {
        section: dict(id=user, email=f"{user}@example.com",
                      access_key=f"fixture-{index}", secret_key=f"fixture-{index}-test-secret")
        for index, (section, user) in enumerate(users.items())
    }
    identity = {}

    def run(work, endpoint, env):
        address = urlsplit(endpoint)
        config = ConfigParser()
        config["DEFAULT"] = {"host": address.hostname, "port": str(address.port), "is_secure": "False",
                             "ssl_verify": "False", "lc_debug_interval": "10"}
        config["fixtures"] = {"bucket prefix": "s3t-{random}-", "iam name prefix": "s3-tests-",
                              "iam path prefix": "/s3-tests/"}
        if identity:
            config["webidentity"] = identity
        config["s3 main"] = dict(display_name="objelith", user_id="objelith", email="objelith@example.com",
                                 access_key=env["AWS_ACCESS_KEY_ID"], secret_key=env["AWS_SECRET_ACCESS_KEY"],
                                 api_name="default")
        for section, account in accounts.items():
            config[section] = dict(display_name=account["id"], user_id=account["id"], email=account["email"],
                                   access_key=account["access_key"], secret_key=account["secret_key"])
        config["s3 tenant"]["tenant"] = "testx"
        for section in ("iam root", "iam alt root"):
            config[section]["account_id"] = accounts[section]["id"]
        config_file = work/"s3-tests.conf"
        with config_file.open("w") as stream:
            config.write(stream)
        command = [python, "-m", "pytest", "s3tests/functional", "-q", "-p", "no:cacheprovider",
                   "--timeout", "180", f"--junitxml={junit}"]
        if args.k:
            command += ["-k", args.k]
        if args.m:
            command += ["-m", args.m]
        env = dict(env, S3TEST_CONF=str(config_file), AWS_ENDPOINT_URL=endpoint,
                   AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="false", PYTHONDONTWRITEBYTECODE="1")
        with (output/"results.log").open("w") as log:
            return subprocess.run(command, cwd=suite, env=env, stdout=log, stderr=subprocess.STDOUT).returncode

    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        users_file = Path(tmp)/"users.json"
        users_file.write_text(json.dumps(list(accounts.values())))
        server_env = {"OBJELITH_USERS_FILE": str(users_file), "OBJELITH_LIFECYCLE_DAY_SECS": "10",
                      "OBJELITH_ACCESS_LOG_SECS": "3"}
        if args.web_identity:
            realm = "s3anvil"
            environment, issue, thumbprint = stack.enter_context(oidc_issuer(realm))
            server_env.update(environment)
            tags = {"Department": ["Engineering", "Marketing"]}
            identity.update(KC_REALM=realm, aud="s3anvil", azp="s3anvil", sub="benchmark",
                            token=issue(), thumbprint=thumbprint,
                            user_token=issue(**{"https://aws.amazon.com/tags": {"principal_tags": tags}}))
        exit_code = with_objelith(run, server_env=server_env)

    if junit.is_file():
        result = ElementTree.parse(junit).find("testsuite")
        counts = {name: int(result.attrib[name]) for name in ("tests", "errors", "failures", "skipped")}
        counts["passed"] = counts["tests"] - counts["errors"] - counts["failures"] - counts["skipped"]
        modules = defaultdict(Counter)
        failed_cases = []
        skipped_cases = []
        for case in result.findall("testcase"):
            module = case.attrib["classname"].split(".")[-1]
            status = next((name for name in ("error", "failure", "skipped") if case.find(name) is not None), "passed")
            modules[module][{"error": "errors", "failure": "failures"}.get(status, status)] += 1
            if status != "passed":
                cases = skipped_cases if status == "skipped" else failed_cases
                cases.append(f"s3tests/functional/{module}.py::{case.attrib['name']}")
        summary = dict(seconds=float(result.attrib["time"]), summary=counts, selection=args.k,
                       marker=args.m, web_identity=args.web_identity,
                       distinct_credentials=True,
                       objelith_binary_sha256=digest, modules=dict(sorted(modules.items())),
                       failed_cases=sorted(failed_cases), skipped_cases=sorted(skipped_cases))
        (output/"summary.json").write_text(json.dumps(summary, indent=2)+"\n")
        print(json.dumps(summary))
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
