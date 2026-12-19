from datetime import UTC, datetime, timedelta
import csv
import json
import math
from pathlib import Path
import subprocess
import sys

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                    "anvil:objelith-secret", "-X", "PUT", endpoint+"/scheduled"], check=True)

    def cli(*args, check=True):
        return subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=8, check=check)

    args = ("bench", "put", "--bucket", "scheduled", "--endpoint", endpoint, "--objects", "4", "--output", work/"runs")
    stale = cli(*args, "--start-at", "2001-01-01T00:00:00Z", check=False)
    assert stale.returncode and "in the past" in stale.stderr and not (work/"runs").exists(), stale
    if sys.platform == "linux":
        invalid = cli(*args, "--interface", "missing-anvil", check=False)
        assert invalid.returncode and "bind S3 interface" in invalid.stderr and not (work/"runs").exists()
        args += ("--interface", "lo")
    path = Path(cli(*args).stdout.splitlines()[0])
    listing = cli("bench", "list", path)
    assert json.loads(listing.stdout)["successful"] == 4
    start = datetime.now(UTC) + timedelta(seconds=2)
    result = cli("distributed", "get", path, "--agent", "local", "--agent", "local",
                 "--concurrency", "2", "--start-at", start.isoformat(), "--max-start-skew-ms", "1000")
    assert datetime.now(UTC) >= start
    report = json.loads(result.stdout)
    assert report["successful"] == 4 and 0 <= report["start_delay_us"] < 1000000, report
    assert 0 < report["elapsed_s"] < 2, report
    assert 0 <= report["agent_start_spread_us"] <= 1000000
    assert report["phase_start_unix_us"] >= int(start.timestamp()*1000000)
    assert cli("bench", "get", path, "--max-start-skew-ms", "1000", check=False).returncode
    command = ["distributed", "get", path, "--agent", "local", "--agent", "local",
               "--rate", "4", "--end-rate", "12", "--duration", "1", "--concurrency", "4", "--burst-size", "2"]
    report = json.loads(cli(*command, "--trace").stdout)
    assert report["scheduled"] == report["successful"] == 8, report
    times = {}
    for file in path.glob(f"trace-{report['trace_id']}-*.tsv.zst"):
        trace = subprocess.check_output(["zstd", "-qdc", file], text=True)
        for row in csv.DictReader(trace.splitlines(), delimiter="\t"):
            times[int(row["index"])] = int(row["start_us"])
    assert sorted(times) == list(range(8))
    for i, t in times.items():
        assert abs(t - 500000*(math.sqrt(1 + i-i%2) - 1)) <= 1
    assert cli(*command, "--poisson", check=False).returncode
    # The last arrivals fall within the timer's 1 ms resolution of the deadline. Idle workers must still send them.
    for _ in range(3):
        report = json.loads(cli("bench", "get", path, "--rate", "2000", "--duration", "1", "--concurrency", "256").stdout)
        assert report["scheduled"] == report["successful"] == 2000 and not report["missed"], report
    assert cli("bench", "get", path, "--end-rate", "10", check=False).returncode
    cli("clean", path)


if __name__ == "__main__":
    with_objelith(exercise)
    print("Scheduled two-agent start and stale timestamp rejection passed")
