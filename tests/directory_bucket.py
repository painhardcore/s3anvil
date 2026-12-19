import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape

from objelith import CLI


def exercise():
    bucket = "bench--use1-az1--x-s3"
    objects = {"external": b"keep"}
    writes = []
    requests = []

    class DirectoryEndpoint(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def reply(self, body=b"", status=200, content_length=None, content_range=None):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body) if content_length is None else content_length))
            self.send_header("Content-Type", "application/xml")
            if content_range is not None:
                self.send_header("Content-Range", content_range)
            self.end_headers()
            self.wfile.write(body)

        def dispatch(self):
            url = urlsplit(self.path)
            assert url.path.startswith(f"/{bucket}/")
            key = url.path.removeprefix(f"/{bucket}/")
            query = parse_qs(url.query, keep_blank_values=True)
            requests.append((self.command, key, query))
            if "session" in query:
                assert self.command == "GET" and "Credential=test/" in self.headers["Authorization"]
                self.reply(b"<CreateSessionResult><Credentials><AccessKeyId>session-access</AccessKeyId>"
                           b"<SecretAccessKey>session-secret</SecretAccessKey><SessionToken>session-token</SessionToken>"
                           b"<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>")
                return
            assert "Credential=session-access/" in self.headers["Authorization"], self.headers
            assert self.headers["x-amz-s3session-token"] == "session-token"
            if "uploads" in query:
                assert self.command == "GET" and query["prefix"][0].endswith("/")
                self.reply(b"<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>")
            elif "list-type" in query:
                prefix, = query["prefix"]
                assert prefix.endswith("/")
                rows = "".join(f"<Contents><Key>{escape(name)}</Key><Size>{len(value)}</Size></Contents>"
                               for name, value in sorted(objects.items(), reverse=True) if name.startswith(prefix))
                self.reply(f"<ListBucketResult>{rows}<IsTruncated>false</IsTruncated></ListBucketResult>".encode())
            elif self.command == "PUT":
                body = self.rfile.read(int(self.headers["Content-Length"]))
                offset = self.headers.get("x-amz-write-offset-bytes")
                writes.append((key, offset, body, self.headers.get("x-amz-checksum-crc64nvme")))
                if offset is not None:
                    assert int(offset) == len(objects[key])
                    body = objects[key] + body
                objects[key] = body
                self.reply()
            elif self.command == "GET":
                data = objects[key]
                span = self.headers.get("Range")
                if span is None:
                    self.reply(data)
                else:
                    start, end = map(int, span.removeprefix("bytes=").split("-"))
                    self.reply(data[start:end + 1], status=206, content_range=f"bytes {start}-{end}/{len(data)}")
            elif self.command == "HEAD":
                self.reply(content_length=len(objects[key]))
            elif self.command == "DELETE":
                del objects[key]
                self.reply(status=204)
            else:
                raise AssertionError((self.command, self.path))

        do_GET = do_PUT = do_HEAD = do_DELETE = dispatch

    with ThreadingHTTPServer(("127.0.0.1", 0), DirectoryEndpoint) as server, tempfile.TemporaryDirectory() as work:
        listener = Thread(target=server.serve_forever)
        listener.start()
        env = dict(os.environ, AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="fixture",
                   AWS_EC2_METADATA_DISABLED="true", AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true")
        for key in ("AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN", "AWS_S3_DISABLE_EXPRESS_SESSION_AUTH"):
            env.pop(key, None)

        def cli(*args):
            result = subprocess.run([CLI, *args], env=env, text=True, capture_output=True, timeout=15)
            assert result.returncode == 0, (result.args, result.stdout, result.stderr)
            return result.stdout.splitlines()

        try:
            path, put = cli("bench", "put", "--bucket", bucket, "--objects", "2", "--size", "32", "--concurrency", "1",
                            "--endpoint", f"http://127.0.0.1:{server.server_port}", "--output", work)
            run = Path(path)
            assert json.loads(put)["bytes"] == 64
            assert json.loads(cli("bench", "stat", run, "--concurrency", "1")[0])["successful"] == 2
            assert json.loads(cli("test", run, "--concurrency", "1")[0])["bytes"] == 64
            assert json.loads(cli("bench", "range", run, "--byte-range", "1-30/5", "--concurrency", "1")[0])["bytes"] == 10
            assert json.loads(cli("bench", "list-scan", run)[0])["successful"] == 1
            assert json.loads(cli("bench", "append", run, "--requests", "1")[0])["bytes"] == 32
            (_, seed_offset, seed, seed_crc), (key, offset, payload, append_crc) = writes[-2:]
            assert seed_offset is None and seed == b"abc" and seed_crc
            assert offset == "3" and len(payload) == 32 and append_crc
            assert objects[key] == b"abc" + payload
            cli("clean", run)
            cli("clean", run)
            assert objects == {"external": b"keep"}
            assert sum("session" in query for _, _, query in requests) == 8, requests
            assert all("versions" not in query for _, _, query in requests), requests
        finally:
            server.shutdown()
            listener.join()


if __name__ == "__main__":
    exercise()
    print("S3 Express directory bucket session, append and cleanup HTTP contracts passed")
