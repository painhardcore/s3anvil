import json
import os
from pathlib import Path
import subprocess
import tempfile

from objelith import CLI


def exercise(work):
    scenario = work/"scenario.json"
    output = work/"runs"
    data = dict(managed_buckets=2, endpoint="https://node{1...2}.invalid", objects=4,
                size={"$var": "SIZE"}, concurrency=4, output=str(output), seed=1,
                virtual_host=False, sse_kms_key_id="private-key-id")
    agents = ["local", "local"]
    spec = dict(version=1, dataset=data, cleanup=True,
                phases=[dict(op="put", load=dict(requests=6)), dict(parallel=[
                    dict(op="get", agents=agents, load=dict(duration_s=2, rate=5)),
                    dict(op="stat", concurrency=1, load=dict(requests=3))])],
                warmup=[dict(op="get", agents=agents)])

    def run(*flags, error=None):
        scenario.write_text(json.dumps(spec))
        command = [CLI, "run", scenario, "--var", "SIZE=512", *flags]
        result = subprocess.run(command, timeout=5, capture_output=True, text=True)
        assert not output.exists()
        assert "private-key-id" not in result.stdout + result.stderr
        if error:
            assert result.returncode and error in result.stderr, result
        else:
            assert result.returncode == 0, result.stderr
            return json.loads(result.stdout)

    preview = run("--preview", "--max-objects", "10", "--max-requests", "27", "--max-bytes", "12288")
    assert preview["bounds"] == dict(requests=27, object_writes=10, payload_bytes=12288)
    assert preview["endpoints"] == ["https://node1.invalid", "https://node2.invalid"]
    assert preview["delete_managed_buckets"] and "{run}" in preview["buckets"][0]
    assert [s["stage"] for s in preview["stages"]] == ["prepare", "measure", "warmup", "measure"]
    assert preview["stages"][-1]["concurrency"] == 5
    assert preview["stages"][-1]["groups"][0]["shards"] == 2
    for name, value in [("objects", 9), ("requests", 26), ("bytes", 12287)]:
        run("--max-"+name, str(value), error="exceeds --max-"+name)
    prices = work/"prices.json"
    card = dict(per_1000_requests=2, per_gib_transferred=3, per_gib_month=4, retention_hours=730)
    prices.write_text(json.dumps(card))
    cost = run("--preview", "--prices", prices)["estimated_cost"]
    assert cost["requests"] == 0.054 and cost["transfer"] == 12288*3/2**30
    assert cost["storage"] == 5120*4/2**30 and cost["total"] == sum(cost[k] for k in ("requests", "transfer", "storage"))
    prices.write_text(json.dumps(dict(card, retention_hours=-1)))
    run("--preview", "--prices", prices, error="nonnegative")
    prices.write_text(json.dumps(card))
    spec["phases"][-1] = dict(op="get", load=dict(duration_s=1))
    assert run("--preview")["bounds"]["requests"] is None
    assert run("--preview", "--prices", prices)["estimated_cost"]["total"] is None
    run("--max-requests", "100", error="cannot prove")
    spec["phases"][-1]["load"] = dict(restore_wait_s=10)
    run("--preview", error="restore-wait requires restore")
    run(error="restore-wait requires restore")
    spec["phases"][-1]["load"] = dict(requests=2, pause_s=3)
    assert run("--preview")["stages"][-1]["groups"][0]["pause_s"] == 3
    spec["phases"][-1]["load"]["start_at"] = "2099-01-01T00:00:00Z"
    run("--preview", error="scheduled start")
    del spec["phases"][-1]["load"]["start_at"]
    data["region"] = "US East"
    run("--preview", error="region must use")
    data["region"] = "us-east-1"
    for endpoint in ["https://node.invalid/X-Amz-Signature=x", "https://node.invalid/private-label"]:
        data["endpoint"] = endpoint
        os.environ["S3ANVIL_SIGNED_OPTIONS"] = json.dumps({"headers": {"X-Test": "private-label"}})
        try:
            run("--preview", error="without credentials")
        finally:
            del os.environ["S3ANVIL_SIGNED_OPTIONS"]


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        exercise(Path(tmp))
    print("Scenario preview and workload limits passed")
