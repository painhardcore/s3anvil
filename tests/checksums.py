import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import subprocess
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from xml.etree import ElementTree

from objelith import CLI, with_objelith


def exercise(work, endpoint, env):
    size = 5 << 20
    vectors = {
        "XXHASH64": {32: "9um+XXBjLPU=", size: "hUXCHTdzbX4="},
        "XXHASH3": {32: "oFcnHJBxyZ0=", size: "JprF9uH7f8A="},
        "XXHASH128": {32: "mgJtlrPA8PygVycckHHJnQ==", size: "q1ASIMZI7BYmmsX24ft/wA=="},
    }

    def digest(length):
        if algorithm in vectors:
            return vectors[algorithm][length]
        return base64.b64encode(hashlib.new(algorithm, bytes(length)).digest()).decode()

    class Storage(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, body=b"", checksum=None):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"opaque"')
            if checksum:
                self.send_header(header, checksum)
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            received.append((len(data), self.headers.get(header)))
            value = digest(len(data))
            if corrupt:
                value = base64.b64encode(bytes(len(base64.b64decode(value)))).decode()
            self.respond(checksum=None if content_md5 else value)

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if "uploads" in parse_qs(urlsplit(self.path).query, keep_blank_values=True):
                creates.append((self.headers.get("x-amz-checksum-algorithm"), self.headers.get("x-amz-checksum-type")))
                self.respond(b"<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>")
            else:
                tag = "Checksum"+algorithm
                receipts.extend(n.text for n in ElementTree.fromstring(body).findall(".//{*}"+tag))
                result = "" if content_md5 else f"<{tag}>{digest(32)}-2</{tag}>"
                self.respond(f"<CompleteMultipartUploadResult>{result}</CompleteMultipartUploadResult>".encode())

        def do_GET(self):
            self.respond(bytes(32), None if content_md5 else digest(32))

    def command(op, name, url, length):
        return [CLI, "bench", op, "--bucket", "checksums", "--endpoint", url, "--objects", "1",
                "--size", str(length), "--output", work/"runs", "--checksum", name, "--zero-payload"]

    def cli(*args):
        return subprocess.check_output(args, env=env, text=True, timeout=30).splitlines()

    with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}"
        for name, algorithm in [("md5", "MD5"), ("md5cs", "MD5"), ("xxh64", "XXHASH64"), ("xxh3", "XXHASH3"),
                                ("xxh128", "XXHASH128"), ("sha512", "SHA512")]:
            content_md5 = name == "md5"
            header = "Content-MD5" if content_md5 else "x-amz-checksum-"+algorithm.lower()
            received, creates, receipts = [], [], []
            corrupt = False
            put = command("put", name, url, 32)
            run, summary = cli(*put)
            assert json.loads(summary)["successful"] == 1
            assert json.loads(cli(CLI, "test", run)[0])["successful"] == 1
            cli(*command("multipart-put", name, url, size+32), "--part-size", str(size))
            assert received == [(n, digest(n)) for n in (32, size, 32)], (name, received)
            if not content_md5:
                assert creates == [(algorithm, "COMPOSITE")], creates
                assert receipts == [digest(size), digest(32)], (name, receipts)
                corrupt = True
                bad = subprocess.run(put, env=env, text=True, capture_output=True, timeout=10)
                assert bad.returncode and "checksum differs" in bad.stdout, bad
        server.shutdown()

    subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                    "--user", "anvil:objelith-secret", "-X", "PUT", endpoint+"/checksums"], check=True)
    for name in ("crc32-fo", "crc32c-fo", "md5"):
        run, _ = cli(*command("multipart-put", name, endpoint, size+32), "--part-size", str(size))
        assert json.loads(cli(CLI, "test", run)[0])["bytes"] == size+32
        cli(CLI, "clean", run)


if __name__ == "__main__":
    with_objelith(exercise)
