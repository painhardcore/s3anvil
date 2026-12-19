import base64
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
import time

from objelith import CLI, with_objelith


def encoded(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")


@contextmanager
def oidc_issuer(realm=None):
    with tempfile.TemporaryDirectory() as tmp:
        key = Path(tmp)/"issuer.pem"
        subprocess.run(["openssl", "genrsa", "-out", key, "2048"], check=True, capture_output=True)
        modulus = subprocess.check_output(["openssl", "rsa", "-in", key, "-noout", "-modulus"], text=True)
        jwk = {"kty": "RSA", "kid": "test", "alg": "RS256",
               "n": encoded(bytes.fromhex(modulus.strip().split("=", 1)[1])).decode(), "e": "AQAB"}

        path = f"/auth/realms/{realm}" if realm else ""
        cert = subprocess.check_output(["openssl", "req", "-new", "-x509", "-key", key, "-days", "1",
                                        "-outform", "DER", "-subj", "/CN=localhost"])
        thumbprint = hashlib.sha1(cert).hexdigest()

        class Issuer(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == path + "/.well-known/openid-configuration":
                    document = {"issuer": issuer, "jwks_uri": issuer+"/jwks",
                                "authorization_endpoint": issuer+"/authorize", "token_endpoint": issuer+"/token"}
                elif self.path == path + "/jwks":
                    document = {"keys": [jwk]}
                else:
                    self.send_error(404)
                    return
                body = json.dumps(document).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 8080 if realm else 0), Issuer) as server:
            host = "localhost" if realm else "127.0.0.1"
            issuer = f"http://{host}:{server.server_port}{path}"

            def issue(**claims):
                now = int(time.time())
                body = {"iss": issuer, "aud": "s3anvil", "sub": "benchmark", "azp": "s3anvil",
                        "iat": now, "exp": now + (7200 if realm else 600), **claims}
                header = {"alg": "RS256", "kid": "test", "typ": "JWT"}
                unsigned = b".".join(encoded(json.dumps(value).encode()) for value in (header, body))
                signature = subprocess.check_output(["openssl", "dgst", "-sha256", "-sign", key], input=unsigned)
                return (unsigned + b"." + encoded(signature)).decode()

            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                yield {"OBJELITH_OIDC_ISSUER": issuer, "OBJELITH_OIDC_CLIENT_ID": "s3anvil"}, issue, thumbprint
            finally:
                server.shutdown()
                thread.join()


def exercise():
    with oidc_issuer() as (environment, issue, _):
        def run(work, endpoint, env):
            token_file = work/"web-token"
            profile = work/"empty-config"
            profile.touch()
            subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                            "anvil:objelith-secret", "-X", "PUT", endpoint+"/sts-test"], check=True)
            session = {name: value for name, value in env.items() if not name.startswith("AWS_")}
            session.update(AWS_ENDPOINT_URL_STS=endpoint, AWS_EC2_METADATA_DISABLED="true",
                           AWS_CONFIG_FILE=str(profile), AWS_SHARED_CREDENTIALS_FILE=str(profile),
                           AWS_ROLE_ARN="arn:aws:iam::000000000000:role/test",
                           AWS_WEB_IDENTITY_TOKEN_FILE=str(token_file))

            def token(policy, audience="s3anvil"):
                token_file.write_text(issue(policy=policy, aud=audience))

            def cli(*args, check=True):
                return subprocess.run([CLI, *args], env=session, text=True, capture_output=True,
                                      check=check, timeout=20)

            token("readwrite")
            prepared = cli("bench", "put", "--endpoint", endpoint, "--bucket", "sts-test",
                           "--objects", "2", "--output", work/"runs")
            run, report = prepared.stdout.splitlines()
            assert json.loads(report)["successful"] == 2, report
            token("readonly")
            assert json.loads(cli("test", run).stdout)["bytes"] == 8192
            assert json.loads(cli("bench", "list", run).stdout)["successful"] == 2
            denied = cli("bench", "delete", run, check=False)
            assert denied.returncode and json.loads(denied.stdout)["failed"] == 2, denied
            token("readwrite", "wrong-audience")
            assert cli("test", run, check=False).returncode
            token("readwrite")
            cli("clean", run)

        with_objelith(run, server_env=environment)


if __name__ == "__main__":
    exercise()
    print("Objelith web identity credentials passed native S3 and SDK authorization checks")
