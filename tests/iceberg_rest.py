import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
from urllib.parse import unquote, urlsplit

from objelith import CLI


def exercise():
    namespace = None
    table = "table_0000000000000000"
    view = "view_0000000000000000"
    table_metadata = {"table-uuid": "f6e5d37f-1577-408c-aef7-bab5f842ef11"}
    view_metadata = {"view-uuid": "066c82ca-36dd-42da-bb6f-4e8cc4b39b6a", "current-version-id": 1}
    view_response = {"metadata-location": "s3://warehouse/view.json", "metadata": view_metadata}
    trace = []
    plans = []

    def file_task(name):
        return {"data-file": {"content": "data", "file-format": "PARQUET", "spec-id": 0,
                              "partition": [], "file-path": f"s3://warehouse/{name}",
                              "record-count": 10, "file-size-in-bytes": 512}}

    class Catalog(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def dispatch(self):
            nonlocal namespace
            data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            data = json.loads(data) if data else None
            path = urlsplit(self.path)
            method = self.command
            assert self.headers["Authorization"] == "Bearer test-catalog"
            if path.path == "/iceberg/v1/config":
                assert method == "GET" and unquote(path.query) == "warehouse=s3://warehouse"
                return 200, {"defaults": {"prefix": "warehouse west"}}
            base = "/iceberg/v1/warehouse%20west/namespaces"
            assert path.path.startswith(base)
            relative = path.path.removeprefix(base)
            if relative == "" and method == "POST":
                namespace, = data["namespace"]
                assert namespace.startswith("s3anvil_") and len(namespace) == 40
                return 200, data
            assert relative == f"/{namespace}" or relative.startswith(f"/{namespace}/")
            resource = relative.removeprefix(f"/{namespace}")
            trace.append((method, resource))
            if resource == "/tables" and method == "POST":
                assert data["name"] == table and data["schema"]["fields"][0]["name"] == "id"
                return 200, {"metadata-location": "s3://warehouse/table.json", "metadata": table_metadata}
            if resource == "/views":
                if method == "POST":
                    version = data["view-version"]
                    assert data["name"] == view and version["default-namespace"] == [namespace]
                    assert version["representations"] == [
                        {"type": "sql", "sql": f"SELECT id FROM {table}", "dialect": "ansi"}
                    ]
                    view_metadata.update(versions=[version], properties=data["properties"])
                    return 200, view_response
                assert method == "GET"
                return 200, {"identifiers": [{"namespace": [namespace], "name": view}]}
            if resource == f"/views/{view}":
                if method == "POST":
                    assert data["identifier"] == {"namespace": [namespace], "name": view}
                    update, = data["updates"]
                    assert update["action"] == "set-properties"
                    view_metadata["properties"].update(update["updates"])
                if method in ("HEAD", "DELETE"):
                    return 204, None
                return 200, view_response
            if resource == f"/tables/{table}/plan":
                assert method == "POST" and data == {}
                mode = plans.pop(0)
                if mode == "completed":
                    return 200, {"status": mode, "plan-id": "direct", "file-scan-tasks": [file_task("one")]}
                if mode == "failed":
                    return 200, {"status": mode}
                if mode == "empty":
                    return 200, {"status": "completed", "plan-id": "empty"}
                if mode == "unsupported":
                    return 404, {}
                return 200, {"status": "submitted", "plan-id": mode}
            if resource == f"/tables/{table}/plan/token%20%2F%2B%25":
                assert method == "GET"
                return 200, {"status": "completed", "file-scan-tasks": [file_task("two")],
                             "plan-tasks": ["fetch/first"]}
            if resource == f"/tables/{table}/plan/loop":
                if method == "DELETE":
                    return 204, None
                assert method == "GET"
                return 200, {"status": "completed", "plan-tasks": ["fetch/loop"]}
            if resource == f"/tables/{table}/tasks":
                assert method == "POST"
                if data == {"plan-task": "fetch/first"}:
                    return 200, {"plan-tasks": ["fetch/second"]}
                if data == {"plan-task": "fetch/second"}:
                    return 200, {"file-scan-tasks": [file_task("three")]}
                assert data == {"plan-task": "fetch/loop"}
                return 200, {"plan-tasks": ["fetch/loop"]}
            if method == "DELETE" and resource in ("", f"/tables/{table}"):
                return 204, None
            raise AssertionError((method, self.path))

        def handle_request(self):
            status, value = self.dispatch()
            body = b"" if value is None else json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = do_DELETE = do_HEAD = handle_request

    with HTTPServer(("127.0.0.1", 0), Catalog) as server, tempfile.TemporaryDirectory() as tmp:
        worker = Thread(target=server.serve_forever)
        worker.start()
        env = dict(os.environ, ICEBERG_TOKEN="test-catalog")
        for key in ("ICEBERG_CLIENT_ID", "ICEBERG_CLIENT_SECRET"):
            env.pop(key, None)

        def cli(*args, check=True):
            return subprocess.run([CLI, *args], env=env, text=True, capture_output=True,
                                  timeout=15, check=check)

        def measure(command, count, *flags):
            result = json.loads(cli("iceberg", command, run, "--requests", str(count),
                                    "--concurrency", "1", *flags).stdout)
            assert result["successful"] == count and result["failed"] == 0 and result["bytes"] > 0, result

        try:
            run = Path(cli("iceberg", "prepare", "--endpoint", f"http://127.0.0.1:{server.server_port}/iceberg",
                           "--warehouse", "s3://warehouse", "--tables", "1", "--views",
                           "--output", tmp).stdout.splitlines()[0])
            assert json.loads((run/"manifest.json").read_text())["iceberg_views"]
            measure("catalog-views", 3)
            measure("catalog-view-commits", 1)
            assert view_metadata["properties"]["s3anvil.commit"].endswith("-0")
            assert trace[:6] == [("POST", "/tables"), ("POST", "/views"), ("GET", "/views"),
                                 ("HEAD", f"/views/{view}"), ("GET", f"/views/{view}"),
                                 ("POST", f"/views/{view}")], trace

            plans.extend(["completed", "token /+%"])
            measure("catalog-plan", 2, "--require-scan-files")
            assert trace[6:] == [
                ("POST", f"/tables/{table}/plan"), ("POST", f"/tables/{table}/plan"),
                ("GET", f"/tables/{table}/plan/token%20%2F%2B%25"),
                ("POST", f"/tables/{table}/tasks"), ("POST", f"/tables/{table}/tasks")
            ], trace
            for mode, message in (("loop", "repeated Iceberg plan task"), ("failed", "returned"),
                                  ("unsupported", "404"), ("empty", "no file scan tasks")):
                plans.append(mode)
                result = cli("iceberg", "catalog-plan", run, "--require-scan-files", check=False)
                report = json.loads(result.stdout)
                assert result.returncode and report["failed"] == 1 and message in report["first_error"], report
            assert ("DELETE", f"/tables/{table}/plan/loop") in trace, trace
            cli("clean", run)
            assert trace[-3:] == [("DELETE", f"/views/{view}"), ("DELETE", f"/tables/{table}"),
                                  ("DELETE", "")], trace
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    exercise()
    print("Iceberg view and server-side scan planning HTTP contracts passed")
