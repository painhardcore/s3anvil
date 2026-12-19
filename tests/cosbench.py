import json
from pathlib import Path
import subprocess
import time

from objelith import CLI, with_objelith


WORKLOAD = """<workload name="split">
  <storage type="s3" config="accesskey=ignored-key;secretkey=ignored-secret;endpoint=http://invalid"/>
  <workflow>
    <workstage name="init"><work type="init" workers="1" config="cprefix=cos;containers=r(1,2)"/></workstage>
    <workstage name="prepare">
      <work type="prepare" workers="2" config="cprefix=cos;containers=r(1,2);objects=r(1,4);sizes=c(1)KB"/>
    </workstage>
    <workstage name="measure">
      <work name="mixed" workers="2" runtime="1">
        <operation type="read" ratio="80" config="cprefix=cos;containers=u(1,2);objects=u(1,4)"/>
        <operation type="write" ratio="20" config="cprefix=cos;containers=u(1,2);objects=u(5,8);sizes=c(1)KB"/>
      </work>
      <work name="read" workers="2" runtime="1">
        <operation type="read" config="cprefix=cos;containers=u(1,2);objects=u(1,4)"/>
      </work>
    </workstage>
    <workstage name="cleanup"><work type="cleanup" workers="2"
      config="cprefix=cos;containers=r(1,2);objects=r(1,8)"/></workstage>
    <workstage name="dispose"><work type="dispose" workers="1" config="cprefix=cos;containers=r(1,2)"/></workstage>
  </workflow>
</workload>"""


def exercise(work, endpoint, env):
    scenario = work/"cosbench.xml"
    scenario.write_text(WORKLOAD)
    local = [CLI, "run-cosbench", scenario, "--endpoint", endpoint, "--output", work/"runs"]
    command = [*local, "--agent", "local", "--agent", "local"]
    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    path, prepared, *measured = result.stdout.splitlines()
    run = Path(path)
    assert json.loads(prepared)["successful"] == 8 and len(measured) == 2, result
    for row in map(json.loads, measured):
        assert row["failed"] == 0 and row["successful"] > 0 and row["bytes"] == row["successful"] * 1000, row
    manifest = json.loads((run/"manifest.json").read_text())
    assert manifest["managed_buckets"] and manifest["seed_objects"] == 8 and manifest["objects"] == 16
    assert "ignored-secret" not in str(manifest)
    group = run/"stage-2"
    first, = (group/"group-1").glob("distributed-Mixed-*.json")
    second, = (group/"group-2").glob("distributed-Mixed-*.json")
    mixed = json.loads(first.read_text())
    read = json.loads(second.read_text())
    assert mixed["agents"] == read["agents"] == 2
    assert mixed["load"]["read_scope"] == "0-7@0-1" and mixed["load"]["write_scope"] == "8-15@0-1"
    assert read["load"]["read_scope"] == "0-7@0-1" and "write_scope" not in read["load"]
    buckets = subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                      "--user", "anvil:objelith-secret", endpoint])
    assert run.name.encode() not in buckets

    ramped = WORKLOAD.replace('runtime="1"', 'rampup="1" runtime="1" rampdown="1"', 1)
    scenario.write_text(ramped)
    started = time.monotonic()
    output = subprocess.check_output(command, env=env, text=True, timeout=30)
    assert time.monotonic() - started >= 3, output
    group = Path(output.splitlines()[0])/"stage-2/group-1"
    report, = group.glob("distributed-Mixed-*.json")
    measured = json.loads(report.read_text())
    assert measured["elapsed_s"] == 1 and measured["successful"] > 0, measured
    assert measured["scheduled"] == measured["started"] == measured["successful"]
    for invalid in [ramped.replace('runtime="1"', 'totalOps="10"', 1),
                    ramped.replace('rampdown="1"', 'rampdown="86401"')]:
        scenario.write_text(invalid)
        rejected = subprocess.run(command, env=env, text=True, capture_output=True, timeout=10)
        assert rejected.returncode and "ramp" in rejected.stderr and not rejected.stdout, rejected

    operations = """<work name="inventory" workers="2" totalOps="100">
      <operation type="read" ratio="25" config="cprefix=cos;containers=c(1);objects=c(1)"/>
      <operation type="write" ratio="25" config="cprefix=cos;containers=c(2);objects=c(5);sizes=c(1)KB"/>
      <operation type="list" ratio="25" config="cprefix=cos;containers=s(1,2)"/>
      <operation type="delete" ratio="25" config="cprefix=cos;containers=c(1);objects=c(4)"/>
    </work>"""
    inventory = WORKLOAD[:WORKLOAD.index('<work name="mixed"')] + operations + WORKLOAD[WORKLOAD.index(
        '</workstage>', WORKLOAD.index('<work name="mixed"')):]
    for xml in [inventory, inventory.replace('containers=s(1,2)', 'containers=s(1,2);objects=c(4)')]:
        scenario.write_text(xml)
        result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=30)
        assert result.returncode == 0, (result.stdout, result.stderr)
        row = json.loads(result.stdout.splitlines()[-1])
        assert row["failed"] == 0 and row["bytes"] == 50000, row
        assert {k: v["successful"] for k, v in row["by_op"].items()} == {
            "get": 25, "put": 25, "list": 25, "delete": 25}, row
    after_delete = """<workstage name="probe"><work workers="1" totalOps="1">
      <operation type="read" config="cprefix=cos;containers=c(1);objects=c(4)"/>
    </work></workstage>"""
    scenario.write_text(inventory.replace('<workstage name="cleanup">', after_delete + '<workstage name="cleanup">'))
    probe = subprocess.run(local, env=env, text=True, capture_output=True, timeout=30)
    assert probe.returncode and json.loads(probe.stdout.splitlines()[-1])["failed"] == 1, probe
    buckets = subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                      "--user", "anvil:objelith-secret", endpoint])
    assert Path(probe.stdout.splitlines()[0]).name.encode() not in buckets
    for invalid in [inventory.replace('totalOps="100"', 'totalBytes="40000"'),
                    inventory.replace('objects=c(4)', 'objects=c(6)'),
                    inventory.replace('type="delete"', 'type="list"')]:
        scenario.write_text(invalid)
        rejected = subprocess.run(command, env=env, text=True, capture_output=True, timeout=10)
        assert rejected.returncode and not rejected.stdout, rejected

    scenario.write_text(WORKLOAD.replace("c(1)KB", "u(1,3)KB"))
    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    path, *reports = result.stdout.splitlines()
    manifest = json.loads((Path(path)/"manifest.json").read_text())
    assert manifest["size"] == 3000 and manifest["size_weights"] == "1000:1,2000:1,3000:1", manifest
    prepared, *measured = map(json.loads, reports)
    assert prepared["successful"] == 8 and 8000 < prepared["bytes"] < 24000, prepared
    for row in measured:
        assert row["failed"] == 0 and row["successful"] > 0, row
        assert row["bytes"] % 1000 == 0 and 1000 <= row["bytes"] / row["successful"] <= 3000, row

    finite = WORKLOAD.replace('runtime="1"', 'runtime="0" totalOps="13"', 1).replace('runtime="1"', 'totalBytes="5001"')
    scenario.write_text(finite)
    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    measured = [json.loads(row) for row in result.stdout.splitlines()[2:]]
    assert sorted(row["successful"] for row in measured) == [6, 12], measured
    for invalid in [finite.replace('totalOps="13"', 'totalOps="1"'), finite.replace('c(1)KB', 'u(1,3)KB'),
                    finite.replace('runtime="0"', 'runtime="1"')]:
        scenario.write_text(invalid)
        result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=10)
        assert result.returncode and not result.stdout, result

    selectors = (WORKLOAD.replace('runtime="1"', 'totalOps="12"')
                 .replace('containers=u(1,2)', 'containers=s(1,2)')
                 .replace('objects=u(1,4)', 'objects=s(1,3)')
                 .replace('objects=u(5,8)', 'objects=h(5|5|10,7|8|90)'))
    for sizes in ["s(1,3)KB", "h(1|1|50,3|3|50)KB"]:
        scenario.write_text(selectors.replace("c(1)KB", sizes))
        output = subprocess.check_output(command, env=env, text=True, timeout=30)
        path, prepared, *measured = output.splitlines()
        manifest = json.loads((Path(path)/"manifest.json").read_text())
        assert manifest["size_weights"] == sizes and manifest["size"] == 3000, manifest
        assert manifest["cosbench_groups"][0]["write"]["objects"] == "h(5|5|10,7|8|90)"
        assert all(json.loads(row)["successful"] == 12 for row in measured), measured
        if sizes.startswith("s("):
            assert json.loads(prepared)["bytes"] == 15000, prepared
            read, = (Path(path)/"stage-2/group-2").glob("distributed-Mixed-*.json")
            assert json.loads(read.read_text())["bytes"] == 24000
    for invalid in [selectors.replace("s(1,3)", "s(3,1)"), selectors.replace("s(1,2)", "h(1|3|1)"),
                    selectors.replace("c(1)KB", "h(1|2|0)KB"), selectors.replace("7|8|90", "7|9|90")]:
        scenario.write_text(invalid)
        rejected = subprocess.run(command, env=env, capture_output=True, timeout=10)
        assert rejected.returncode and not rejected.stdout, rejected

    storage = '<storage type="s3" config="accesskey=ignored-key;secretkey=ignored-secret;endpoint=http://invalid"/>'
    delayed = (WORKLOAD
        .replace('<workstage name="prepare">', '<workstage name="pause" closuredelay="1"><work name="pause" type="delay">'
                 '<operation type="delay"/></work></workstage>\n    <workstage name="prepare" closuredelay="1">')
        .replace('<workstage name="cleanup">', '<workstage name="settle" closuredelay="1"><work type="delay"/></workstage>\n'
                 '    <workstage name="cleanup">')
        .replace('<work name="read" workers="2" runtime="1">', '<work name="read" workers="2" runtime="1">' + storage)
        .replace("cprefix=cos;containers=r(1,2);objects=r(1,4)", "hashcheck=true;cprefix=cos;containers=r(1,2);objects=r(1,4)")
        .replace('objects=u(1,4)"/>\n      </work>', 'objects=u(1,4);hashcheck=false"/>\n      </work>'))
    scenario.write_text(delayed)
    started = time.monotonic()
    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert time.monotonic() - started >= 3 and "skipping 1 s of COSBench delay" in result.stderr, result
    prepared, *measured = map(json.loads, result.stdout.splitlines()[1:])
    assert prepared["successful"] == 8 and len(measured) == 2 and all(row["failed"] == 0 for row in measured)
    assert run.name.encode() not in subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                                            "--user", "anvil:objelith-secret", endpoint])
    for invalid, message in [(delayed.replace("hashcheck=true", "hashcheck=yes"), "hashcheck"),
                             (storage.replace("ignored-key", "other-key").join(delayed.rsplit(storage, 1)), "repeat the workload storage"),
                             (delayed.replace('closuredelay="1"', 'closuredelay="x"', 1), "closuredelay"),
                             (delayed.replace('<work type="delay"/>', '<work type="delay"/><work type="init" workers="1" config="cprefix=cos;containers=r(1,2)"/>'), "stage of their own")]:
        scenario.write_text(invalid)
        result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=10)
        assert result.returncode and message in result.stderr and not result.stdout, (message, result)

    native = work/"partial.json"
    native.write_text(json.dumps({"version": 1, "dataset": {"endpoint": endpoint, "managed_buckets": 2,
        "objects": 4, "size": 32, "seed": 1, "concurrency": 2, "virtual_host": False, "output": str(work/"runs")},
        "seed_objects": 2, "phases": ["put"]}))
    output = subprocess.check_output([CLI, "run", native], env=env, text=True)
    partial = Path(output.splitlines()[0])
    try:
        checked = json.loads(subprocess.check_output([CLI, "test", partial], env=env, text=True))
        assert checked["successful"] == 2 and checked["bytes"] == 64, checked
    finally:
        subprocess.run([CLI, "clean", partial], env=env, check=True)


if __name__ == "__main__":
    with_objelith(exercise)
    print("COSBench S3 workflow passed on Objelith")
