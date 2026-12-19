from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
from threading import Barrier, Lock, Thread
from urllib.parse import urlencode, urlsplit
from xml.etree import ElementTree

from pyiceberg.catalog import load_catalog

from objelith import CLI, with_objelith


def collide(work, endpoint, env, run):
    rendezvous = Barrier(2, timeout=15)
    lock = Lock()
    attempts = 0
    statuses = []

    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def forward(self):
            nonlocal attempts
            commit = self.command == "POST" and "/tables/table_" in self.path
            if commit:
                with lock:
                    attempts += 1
                    wait = attempts <= 2
                if wait:
                    rendezvous.wait()
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            upstream = HTTPConnection(urlsplit(endpoint).netloc, timeout=15)
            try:
                headers = {name: value for name, value in self.headers.items()
                           if name.lower() not in ("connection", "host")}
                upstream.request(self.command, self.path, body or None, headers)
                response = upstream.getresponse()
                data = response.read()
                if commit:
                    statuses.append(response.status)
                self.send_response(response.status)
                self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            finally:
                upstream.close()

        do_GET = do_POST = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
        manifest = json.loads((run/"manifest.json").read_text())
        manifest["endpoint"] = f"http://127.0.0.1:{proxy.server_port}/_iceberg"
        worker = Thread(target=proxy.serve_forever)
        worker.start()
        phases = []
        try:
            for index in range(2):
                copy = work/f"contender-{index}"
                copy.mkdir()
                (copy/"manifest.json").write_text(json.dumps(manifest))
                phases.append(subprocess.Popen([CLI, "iceberg", "catalog-append", copy, "--requests", "1",
                                                "--rows-per-file", "3", "--commit-retries", "1"], env=env,
                                               text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE))
            results = []
            for phase in phases:
                out, err = phase.communicate(timeout=30)
                assert phase.returncode == 0, (out, err)
                results.append(json.loads(out))
            assert all(row["successful"] == 1 and row["failed"] == 0 for row in results), results
            assert sum(row["retried"] for row in results) == 1, results
            assert sorted(statuses) == [200, 200, 409], statuses
        finally:
            for phase in phases:
                if phase.poll() is None:
                    phase.kill()
                    phase.communicate()
            proxy.shutdown()
            worker.join()


def exercise(work, endpoint, env):
    env = dict(env, ICEBERG_CLIENT_ID="anvil", ICEBERG_CLIENT_SECRET="objelith-secret")
    env.pop("ICEBERG_TOKEN", None)
    root = endpoint+"/iceberg-data"
    sign = ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "anvil:objelith-secret"]
    subprocess.run(["curl", "-fsS", *sign, "-X", "PUT", root], check=True)

    def cli(*args):
        return subprocess.check_output([CLI, *args], env=env, text=True, timeout=30)

    run = Path(cli("iceberg", "prepare", "--endpoint", endpoint+"/_iceberg", "--data-endpoint", endpoint,
                   "--warehouse", "s3://iceberg-data", "--tables", "2", "--output", work/"runs").strip())
    catalog = load_catalog("test", **{
        "type": "rest", "uri": endpoint+"/_iceberg", "credential": "anvil:objelith-secret",
        "warehouse": "s3://iceberg-data", "s3.access-key-id": "anvil",
        "s3.secret-access-key": "objelith-secret", "s3.region": "us-east-1",
    })
    namespace = "s3anvil_"+run.name.replace("-", "")
    first_snapshots = {}
    for rounds in (1, 2):
        command = ["iceberg", "catalog-append", run] if rounds == 1 else [
            "distributed", "catalog-append", run, "--agent", "local", "--agent", "local"
        ]
        result = json.loads(cli(*command, "--rows-per-file", "5", "--files-per-commit", "2",
                                "--requests", "2", "--concurrency", "2"))
        assert result["successful"] == 2 and result["failed"] == 0 and result["bytes"] > 0, result
        for index in range(2):
            name = (namespace, f"table_{index:016x}")
            table = catalog.load_table(name)
            snapshot = table.current_snapshot()
            assert len(table.snapshots()) == rounds
            if rounds == 1:
                assert snapshot.parent_snapshot_id is None
                first_snapshots[index] = snapshot.snapshot_id
            else:
                assert snapshot.parent_snapshot_id == first_snapshots[index]
                assert snapshot.snapshot_id != first_snapshots[index]
            expected = sorted(list(range(index*10, index*10+10))*rounds)
            assert sorted(table.scan().to_arrow()["id"].to_pylist()) == expected

    collide(work, endpoint, env, run)
    table = catalog.load_table((namespace, "table_0000000000000000"))
    assert len(table.snapshots()) == 4
    expected = sorted(list(range(10))*2 + list(range(3))*2)
    assert sorted(table.scan().to_arrow()["id"].to_pylist()) == expected
    key_prefix = urlsplit(table.location()).path.lstrip("/")+"/data/"
    query = urlencode({"list-type": "2", "prefix": key_prefix})
    listed = ElementTree.fromstring(subprocess.check_output(["curl", "-fsS", *sign, root+"?"+query]))
    assert len(listed.findall("./{*}Contents/{*}Key")) == 6

    cli("clean", run)
    assert (namespace,) not in catalog.list_namespaces()
    query = urlencode({"list-type": "2", "prefix": f"{namespace}/"})
    assert b"<Key>" not in subprocess.check_output(["curl", "-fsS", *sign, root+"?"+query])


if __name__ == "__main__":
    with_objelith(exercise)
    print("Objelith Iceberg snapshot appends and PyIceberg row scans passed")
