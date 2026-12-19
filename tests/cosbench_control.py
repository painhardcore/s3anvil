import json
import os
from pathlib import Path
import signal
import subprocess
import time
from xml.etree import ElementTree

from cosbench import WORKLOAD
from objelith import CLI, with_objelith


def wait_for(check, log):
    for _ in range(150):
        if result := check():
            return result
        time.sleep(0.1)
    raise AssertionError(log.read_text())


def exercise(work, endpoint, env):
    original = Path(env["COSBENCH_REFERENCE_CLI"])
    workload = work/"workload.xml"
    workload.write_text(WORKLOAD)
    long_workload = work/"long.xml"
    later = """<workstage name="later"><work name="later" workers="2" runtime="1">
      <operation type="read" config="cprefix=cos;containers=u(1,2);objects=u(1,4)"/>
    </work></workstage>"""
    long_workload.write_text(WORKLOAD.replace('runtime="1"', 'runtime="20"').replace(
        '<workstage name="cleanup">', later+'<workstage name="cleanup">'))
    runs = work/"runs"
    log = work/"controller.log"
    with log.open("w") as output:
        process = subprocess.Popen([CLI, "serve-cosbench", "--listen", "127.0.0.1:0", "--endpoint", endpoint,
                                    "--output", runs, "--agent", "local", "--agent", "local"],
                                   env=env, stdout=output, stderr=output, start_new_session=True)
        try:
            address = wait_for(lambda: next(iter(log.read_text().splitlines()), ""), log).removeprefix("http://")
            base = f"http://{address}/controller/cli"

            def upstream(*args):
                return subprocess.check_output(["bash", original, *args, address], text=True, timeout=15).strip()

            def curl(*args):
                return subprocess.check_output(["curl", "-sS", *args], text=True, timeout=15).strip()

            def status(id, state):
                return curl(f"{base}/workload.action?id={id}").endswith(f"\t{state}")

            auth = ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "anvil:objelith-secret"]

            def assert_empty():
                buckets = curl(*auth, endpoint)
                assert "s3anvil-" not in buckets, buckets

            def measured_writes(run):
                if not (run/"stage-2/group-2").exists():
                    return False
                manifest = json.loads((run/"manifest.json").read_text())
                response = ElementTree.fromstring(curl(*auth, endpoint+"/"+manifest["bucket"]+"?list-type=2"))
                return int(response.findtext("{*}KeyCount")) > 4

            assert "Total: 0 active workloads" in upstream("info")
            assert upstream("submit", workload) == "Accepted with ID: w1"
            wait_for(lambda: status("w1", "FINISHED"), log)
            first, = runs.iterdir()
            prepared, = first.glob("Put-*.json")
            assert json.loads(prepared.read_text())["successful"] == 8
            measured = list(first.glob("stage-2/group-*/distributed-Mixed-*.json"))
            assert len(measured) == 2 and all(json.loads(p.read_text())["failed"] == 0 for p in measured), measured
            assert_empty()

            assert upstream("submit", long_workload) == "Accepted with ID: w2"
            second = wait_for(lambda: next(iter(set(runs.iterdir()) - {first}), None), log)
            wait_for(lambda: measured_writes(second), log)
            assert "w2\t" in upstream("info")
            assert curl("-o", "/dev/null", "-w", "%{http_code}", "-F", f"config=@{workload}",
                        f"{base}/submit.action") == "409"
            assert upstream("cancel", "w2").endswith("\tPROCESSING")
            wait_for(lambda: status("w2", "CANCELLED"), log)
            assert not list(second.glob("Mixed-*.json")), "cancelled scenario ran its later phase"
            partial = list(second.glob("stage-2/group-*/distributed-Mixed-*.json"))
            assert len(partial) == 2 and all(json.loads(p.read_text())["interrupted"] for p in partial), partial
            assert_empty()

            invalid = work/"invalid.xml"
            invalid.write_text("invalid XML")
            assert curl("-o", "/dev/null", "-w", "%{http_code}", "-F", f"config=@{invalid}",
                        f"{base}/submit.action") == "400"
            invalid.write_bytes(b"x" * (1024 * 1024))
            assert curl("-o", "/dev/null", "-w", "%{http_code}", "-F", f"config=@{invalid}",
                        f"{base}/submit.action") == "413"
            assert curl("-o", "/dev/null", "-w", "%{http_code}", "-H", "Origin: https://example.com",
                        f"{base}/index.action") == "403"
            assert curl("-o", "/dev/null", "-w", "%{http_code}", "-H", "Host: example.com",
                        f"{base}/index.action") == "403"

            assert upstream("submit", long_workload) == "Accepted with ID: w3"
            third = wait_for(lambda: next(iter(set(runs.iterdir()) - {first, second}), None), log)
            wait_for(lambda: measured_writes(third), log)
            os.killpg(process.pid, signal.SIGTERM)
            assert process.wait(timeout=20) == 0, log.read_text()
            assert_empty()
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    with_objelith(exercise)
    print("The original COSBench CLI submitted, inspected, and cancelled Objelith workloads")
