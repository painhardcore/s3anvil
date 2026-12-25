"""How native requests treat connections: what is reused, what is reported and what is counted."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Lock, Thread

from objelith import CLI

COMPLETE = b"<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>"


class Endpoint(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    lock = Lock()
    connections = 0
    requests = []
    mode = ""
    complete = COMPLETE

    def setup(self):
        super().setup()
        self.served = 0
        with self.lock:
            type(self).connections += 1

    def log_message(self, *_):
        pass

    def reply(self, status, body=b"", **headers):
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_request(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.served += 1
        with self.lock:
            self.requests.append(self.command)
        if self.mode == "drop" and self.served == 2:
            self.close_connection = True
        elif self.mode == "throttle":
            self.reply(503, b"<Error><Code>SlowDown</Code></Error>")
        elif self.command == "POST" and self.path.endswith("?uploads="):
            self.reply(200, b"<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>")
        elif self.command == "POST":
            self.reply(200, self.complete)
        else:
            self.reply(204 if self.command == "DELETE" else 200, ETag='"x"')

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = handle_request


def main():
    with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as server:
        server.daemon_threads = True
        Thread(target=server.serve_forever, daemon=True).start()
        endpoint = f"http://127.0.0.1:{server.server_port}"
        config = Path(tmp)/"config"
        config.write_text("")
        env = dict(os.environ, AWS_ACCESS_KEY_ID="anvil", AWS_SECRET_ACCESS_KEY="secret",
                   AWS_EC2_METADATA_DISABLED="true", AWS_CONFIG_FILE=str(config))
        for name in ("AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL", "AWS_PROFILE", "AWS_REQUEST_CHECKSUM_CALCULATION"):
            env.pop(name, None)

        def bench(*args, mode="", complete=COMPLETE):
            Endpoint.connections, Endpoint.requests = 0, []
            Endpoint.mode, Endpoint.complete = mode, complete
            result = subprocess.run([CLI, "bench", *args], env=env, text=True, capture_output=True, timeout=30)
            return result.stdout.splitlines(), result

        base = ["--bucket", "fixture", "--endpoint", endpoint, "--output", Path(tmp)/"runs"]
        put = ["put", *base, "--objects", "8", "--size", "64", "--concurrency", "1"]
        _, result = bench(*put)
        assert not result.returncode and Endpoint.connections == 1, result

        # A request the server received but never answered is a failure, sent once.
        lines, result = bench(*put, mode="drop")
        report = json.loads(lines[-1])
        assert result.returncode and report["failed"] == 4 and report["retried"] == 0, report
        assert len(Endpoint.requests) == 8, Endpoint.requests

        # An error response leaves its connection usable.
        lines, result = bench(*put, mode="throttle")
        assert json.loads(lines[-1])["failed"] == 8, result
        assert Endpoint.connections == 1, Endpoint.connections

        # Part connections outlive one upload.
        size = 5 * 1024**2
        multipart = ["--objects", "6", "--size", str(size + 1), "--part-size", str(size), "--concurrency", "1"]
        lines, result = bench("multipart-put", *base, *multipart, "--part-concurrency", "2")
        assert not result.returncode, result
        assert Endpoint.connections == 3, Endpoint.connections

        # 200 alone does not prove that an upload completed.
        for body in (b"", b"<html>Bad Gateway</html>", b"<CompleteMultipartUploadResult>"):
            lines, result = bench("multipart-put", *base, *multipart, complete=body)
            assert json.loads(lines[-1])["failed"] == 6, (body, result)
            assert Endpoint.requests.count("DELETE") == 6, "a failed upload was not aborted"
    print("Connection reuse, dropped requests and multipart completion passed")


if __name__ == "__main__":
    main()
