import base64
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
from objelith import CLI
from threading import Thread
from urllib.parse import urlsplit


def verify_signatures(work, run, env, cli, payload):
    signed = []
    secret = env["AWS_SECRET_ACCESS_KEY"].encode()
    access = env["AWS_ACCESS_KEY_ID"]

    class Verify(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            auth = self.headers["authorization"]
            token = self.headers["x-amz-security-token"]
            assert token == "session-value"
            if auth.startswith("AWS "):
                string = f"GET\n\n\n{self.headers['Date']}\nx-amz-security-token:{token}\n{self.path}"
                signature = base64.b64encode(hmac.digest(secret, string.encode(), "sha1")).decode()
                assert auth == f"AWS {access}:{signature}"
                signed.append(2)
            else:
                uri = urlsplit(self.path)
                assert uri.query == "x-a=one%20two%2Fthree%2B%26&x-z=%CE%B2"
                date = self.headers["x-amz-date"]
                scope = date[:8]+"/us-east-1/s3/aws4_request"
                names = "consistency-control;host;x-amz-content-sha256;x-amz-date;x-amz-meta-kind;x-amz-security-token;x-test"
                assert self.headers["consistency-control"] == "strong-site"
                assert self.headers["x-test"] == "private-value" and self.headers["x-amz-meta-kind"] == "a b"
                headers = "".join(f"{n}:{self.headers[n]}\n" for n in names.split(";"))
                request = f"GET\n{uri.path}\n{uri.query}\n{headers}\n{names}\n{hashlib.sha256(b'').hexdigest()}"
                string = f"AWS4-HMAC-SHA256\n{date}\n{scope}\n{hashlib.sha256(request.encode()).hexdigest()}"
                key = b"AWS4"+secret
                for field in scope.split("/"):
                    key = hmac.digest(key, field.encode(), "sha256")
                signature = hmac.digest(key, string.encode(), "sha256").hex()
                assert auth == f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={names}, Signature={signature}"
                signed.append(4)
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(("127.0.0.1", 0), Verify) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        path = work/"signing"
        path.mkdir()
        dataset = json.loads((run/"manifest.json").read_text())
        dataset.update(endpoint=f"http://127.0.0.1:{server.server_port}", objects=1)
        (path/"manifest.json").write_text(json.dumps(dataset))
        env["AWS_SESSION_TOKEN"] = "session-value"
        cli("bench", "get", path, "--signature-v2")
        env["S3ANVIL_SIGNED_OPTIONS"] = json.dumps({"headers": {"Consistency-Control": "strong-site",
                                                               "X-Test": "private-value", "x-amz-meta-kind": " a  b "},
                                                    "query": {"x-z": "β", "x-a": "one two/three+&"}})
        cli("distributed", "get", path, "--agent", "local", "--signed-options")
        assert signed == [2, 4]
        for file in path.glob("*.json"):
            assert b"private-value" not in file.read_bytes()
        for flag in ["--signature-v2", "--sdk"]:
            cli("bench", "get", path, "--signed-options", flag, fail=True)
        for option in [{"headers": {"Authorization": "x"}}, {"headers": {"x-test": "a\rb"}},
                       {"headers": {"Consistency-Control": "unsupported"}},
                       {"query": {"uploadId": "x"}}, {"headers": {"x-amz-security-token": "x"}}]:
            env["S3ANVIL_SIGNED_OPTIONS"] = json.dumps(option)
            cli("bench", "get", path, "--signed-options", fail=True)
        assert signed == [2, 4]
        del env["AWS_SESSION_TOKEN"], env["S3ANVIL_SIGNED_OPTIONS"]
        server.shutdown()

def verify_server(work, endpoint, env, bucket, query=False):
    options = {"headers": {"x-amz-meta-kind": "test"}}
    if query:
        options["query"] = {"x-check": "one two/three"}
    local = dict(env, S3ANVIL_SIGNED_OPTIONS=json.dumps(options))

    def command(*args):
        return subprocess.check_output([CLI, *args], env=local, text=True, timeout=15).splitlines()

    for mode in ["--signature-v2", "--signed-options"]:
        path, report = command("bench", "put", "--bucket", bucket, "--endpoint", endpoint,
                               "--size", "32", "--objects", "2", "--output", work/"runs", mode)
        try:
            assert json.loads(report)["successful"] == 2
            for op in ["get", "stat", "range"]:
                result = json.loads(command("bench", op, path, mode)[0])
                assert result["successful"] == 2, result
            if mode == "--signed-options":
                key = f"{endpoint}/{bucket}/s3anvil/{Path(path).name}/0000000000000000"
                credentials = env["AWS_ACCESS_KEY_ID"] + ":" + env["AWS_SECRET_ACCESS_KEY"]
                headers = subprocess.check_output(["curl", "-fsSI", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                                   "--user", credentials, key], text=True)
                assert "x-amz-meta-kind: test" in headers.lower()
        finally:
            command("clean", path)
