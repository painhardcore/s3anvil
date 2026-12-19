from collections import Counter
import csv
import json
from pathlib import Path
import subprocess

from objelith import CLI, interrupt, with_objelith


def exercise(work, endpoint, env):
    subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                    "anvil:objelith-secret", "-X", "PUT", endpoint+"/workers"], check=True)

    def cli(*args):
        result = subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=15)
        assert not result.returncode, result
        return result.stdout.splitlines()

    target = Path(cli("bench", "put", "--bucket", "workers", "--endpoint", endpoint, "--size", "128",
                      "--objects", "101", "--output", work/"runs")[0])
    args = ["distributed", "get", target, "--agent", "local", "--agent", "local", "--concurrency", "4"]

    def assignment(*flags):
        stats = json.loads(cli(*args, "--key-order", "shuffled", "--trace", "--repeat", "3", *flags)[0])
        assert stats["scheduled"] == stats["successful"] == 303 and stats["bytes"] == 303*128
        selected = {}
        traces = list(target.glob(f"trace-{stats['trace_id']}-*.tsv.zst"))
        assert len(traces) == 4
        for trace in traces:
            shard, _ = map(int, trace.stem.split(".")[0].split("-")[-2:])
            lanes = set()
            data = subprocess.check_output(["zstd", "-qdc", trace], text=True)
            for row in csv.DictReader(data.splitlines(), delimiter="\t"):
                index = int(row["index"])
                key = int(row["key_index"])
                assert key % 2 == index // 3 % 2 == shard
                if not flags:
                    lanes.add((index//6*3 + index%3) % 2)
                assert index not in selected
                selected[index] = key
            if not flags:
                assert len(lanes) == 1
        assert sorted(selected) == list(range(303))
        assert Counter(selected.values()) == {key: 3 for key in range(101)}
        assert all(selected[i] == selected[i//3*3] for i in selected)
        return selected

    assert assignment() == assignment("--dynamic")
    sequence = ["get", "stat", "get", "put", "range"]
    run = json.loads(cli("distributed", "mixed", target, "--agent", "local", "--agent", "local",
                         "--sequence", ",".join(sequence), "--trace", "--requests", "100")[0])
    assert run["successful"] == 100
    for path in target.glob(f"trace-{run['trace_id']}-*.tsv.zst"):
        data = subprocess.check_output(["zstd", "-qdc", path], text=True)
        for row in csv.DictReader(data.splitlines(), delimiter="\t"):
            assert sequence[int(row["index"]) % 5] == row["op"].lower()
    live = json.loads(cli("bench", "mixed", target, "--concurrency", "1", "--sequence", "delete,put,stat",
                          "--live-keys", "101", "--requests", "6")[0])
    assert live["successful"] == 6
    for flags in (["--sequence", "get"], ["--repeat", "3", "--requests", "17"], ["--dynamic", "--rate", "1"],
                  ["--repeat", "2", "--key-order", "random"]):
        assert subprocess.run([CLI, *args, *flags], env=env, capture_output=True, timeout=5).returncode
    partial = interrupt([CLI, *args, "--dynamic", "--repeat", "100000"], env)
    assert partial["scheduled"] == 10100000 and partial["cancelled"] > 0
    assert partial["successful"] + partial["cancelled"] == partial["scheduled"]
    assert partial["interrupted"] and partial["unaccounted"] == 0
    cli("clean", target)


if __name__ == "__main__":
    with_objelith(exercise)
