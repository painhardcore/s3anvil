import json
import os
from pathlib import Path
import subprocess
import time

from cosbench import WORKLOAD
from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    root = Path(os.environ["COSBENCH_REFERENCE_CLI"]).resolve().parents[1]
    java = Path(os.environ["ICEBERG_JAVA"]).resolve()
    modules = "api config log log4j core core-web driver driver-web s3 castor".split()
    sources = os.pathsep.join(str(root/f"dev/cosbench-{name}/src") for name in modules)
    jars = os.pathsep.join(str(root/name) for name in ("dev/cosbench-s3/*", "dist/osgi/libs/*"))
    subprocess.run([java.with_name("javac"), "-proc:none", "--release", "11", "-cp", jars,
                    "-sourcepath", sources, "-d", work, Path(__file__).with_name("CosbenchDriver.java"),
                    *(root/"dev/cosbench-config/src/com/intel/cosbench/config").glob("*.java")],
                   check=True, timeout=40)
    workload = (WORKLOAD.replace("ignored-key", "anvil").replace("ignored-secret", "objelith-secret")
                .replace('runtime="1"', 'totalOps="20" interval="1"')
                .replace("objects=u(1,4)", "objects=s(1,4)"))
    scenario = work/"java.xml"
    scenario.write_text(workload)
    classpath = os.pathsep.join([str(work), sources, jars])
    with subprocess.Popen([java, "-cp", classpath, "com.intel.cosbench.driver.handler.CosbenchDriver"],
                          cwd=work) as driver:
        try:
            for _ in range(150):
                if driver.poll() is not None:
                    raise RuntimeError(f"COSBench driver exited with status {driver.returncode}")
                if (work/"port").is_file() and (work/"port").stat().st_size:
                    break
                time.sleep(0.1)
            else:
                raise TimeoutError("COSBench Java driver did not start")
            port = int((work/"port").read_text())
            result = subprocess.run([CLI, "run-cosbench", scenario, "--endpoint", endpoint,
                                     "--driver", f"http://127.0.0.1:{port}/driver", "--output", work/"runs"],
                                    env=env, text=True, capture_output=True, timeout=50)
            assert result.returncode == 0, (result.stderr, result.stdout)
            path, *reports = result.stdout.splitlines()
            assert "objelith-secret" not in result.stdout + result.stderr
            stages = list(map(json.loads, reports))
            assert len(stages) == 5
            assert [len(stage["missions"]) for stage in stages] == [1, 1, 2, 1, 1]
            for stage in stages:
                for mission in stage["missions"]:
                    final = mission[-1]
                    assert final["final"] and final["metrics"], stage
                    for row in final["metrics"]:
                        assert row["sampleCount"] == row["totalSampleCount"], row
            for mission in stages[2]["missions"]:
                assert sum(row["sampleCount"] for row in mission[-1]["metrics"]) == 20, mission
            buckets = subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                               "--user", "anvil:objelith-secret", endpoint])
            assert Path(path).name.encode() not in buckets
        finally:
            driver.terminate()


if __name__ == "__main__":
    with_objelith(exercise)
    print("Pinned COSBench Java driver passed on Objelith")
