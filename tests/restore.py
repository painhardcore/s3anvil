import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from xml.etree import ElementTree

from objelith import CLI


def exercise():
    requests = []
    checked = []
    archive_sizes = {}

    class ArchiveEndpoint(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status, body=b""):
            self.send_response(status)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self):
            key = urlsplit(self.path).path
            archive_sizes[key] = len(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.command, key, self.headers["x-amz-storage-class"]))
            self.reply(200)

        def do_POST(self):
            body = ElementTree.fromstring(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.command, self.path, body.findtext("{*}Days"),
                             body.findtext("{*}GlacierJobParameters/{*}Tier")))
            if len(requests) == 2:
                self.reply(202)
            else:
                self.reply(409, b"<Error><Code>RestoreAlreadyInProgress</Code></Error>")

        def do_HEAD(self):
            checked.append(urlsplit(self.path).path)
            self.send_response(200)
            self.send_header("x-amz-restore", 'ongoing-request="false"')
            self.send_header("x-amz-storage-class", "GLACIER")
            self.send_header("Content-Length", str(archive_sizes[urlsplit(self.path).path]))
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), ArchiveEndpoint) as server, tempfile.TemporaryDirectory() as tmp:
        worker = Thread(target=server.serve_forever)
        worker.start()
        env = dict(os.environ, AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
                   AWS_EC2_METADATA_DISABLED="true", AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true")
        env.pop("AWS_SESSION_TOKEN", None)

        def cli(*args, check=True):
            return subprocess.run([CLI, *args], env=env, text=True, capture_output=True,
                                  timeout=15, check=check)

        try:
            run = Path(cli("bench", "put", "--endpoint", f"http://127.0.0.1:{server.server_port}",
                           "--bucket", "archive", "--archive-class", "glacier", "--objects", "1",
                           "--output", tmp).stdout.splitlines()[0])
            assert requests == [("PUT", f"/archive/s3anvil/{run.name}/0000000000000000", "GLACIER")], requests
            key = requests[0][1]
            assert json.loads(cli("bench", "stat", run).stdout)["successful"] == 1
            checked.clear()
            restore = ("bench", "restore", run, "--restore-days", "3", "--restore-tier", "bulk")
            accepted = json.loads(cli(*restore).stdout)
            assert accepted["successful"] == 1 and accepted["failed"] == 0, accepted
            duplicate = cli(*restore, check=False)
            failed = json.loads(duplicate.stdout)
            assert duplicate.returncode and failed["failed"] == 1 and "RestoreAlreadyInProgress" in failed["first_error"], failed
            restored = json.loads(cli(*restore, "--restore-wait", "2").stdout)
            assert restored["successful"] == 1 and restored["failed"] == 0 and checked == [key], restored
            for method, raw_path, days, tier in requests[1:]:
                path = urlsplit(raw_path)
                assert (method, path.path, days, tier) == ("POST", key, "3", "Bulk"), requests
                assert "restore" in parse_qs(path.query, keep_blank_values=True), requests
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    exercise()
    print("S3 archive and restore HTTP contract passed")
