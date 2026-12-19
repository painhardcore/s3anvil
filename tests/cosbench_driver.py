from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time
from xml.etree import ElementTree

from cosbench import WORKLOAD
from objelith import CLI


def validate_java(work, documents):
    root = Path(os.environ["COSBENCH_REFERENCE_CLI"]).resolve().parents[1]
    java = Path(os.environ["ICEBERG_JAVA"])
    source = "dev/cosbench-config/src"
    jars = "dist/osgi/libs/*"
    harness = work/"MissionCheck.java"
    harness.write_text("""package com.intel.cosbench.config.castor;
import com.intel.cosbench.config.XmlConfig;
public class MissionCheck {
    public static void main(String[] args) {
        for (String file : args)
            new CastorMissionResolver().toMission(new XmlConfig(file));
    }
}
""")
    subprocess.run([java.with_name("javac"), "-proc:none", "--release", "11", "-cp", jars,
                    "-sourcepath", f"{source}:dev/cosbench-log/src:dev/cosbench-log4j/src",
                    "-d", work, harness, *(root/source/"com/intel/cosbench/config").glob("*.java")],
                   cwd=root, check=True, timeout=30)
    files = []
    for i, document in enumerate(documents):
        files.append(work/f"mission-{i}.xml")
        files[-1].write_bytes(document)
    subprocess.run([java, "-cp", f"{work}:{source}:{jars}", "com.intel.cosbench.config.castor.MissionCheck",
                    *files], cwd=root, check=True, timeout=15)


def exercise(work):
    missions = {}
    ready = Event()
    documents = []

    class Driver(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            assert self.path.startswith("/driver/i/") and self.path.endswith(".command")
            command = self.path.split("/")[-1].split(".")[0]
            data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            response = {"succ": True, "code": 200}
            if command == "submit":
                doc = ElementTree.fromstring(data)
                assert doc.tag == "mission" and "cprefix=s3anvil-" in doc.attrib["config"]
                assert "endpoint=http://localhost:9000" in doc.find("storage").attrib["config"]
                assert all("cprefix=s3anvil-" in node.attrib["config"] for node in doc.findall("operation"))
                documents.append(data)
                key = f'{self.server.server_port}-{doc.get("name")}'
                missions[key] = (doc, [])
                response["id"] = key
            else:
                doc, commands = missions[data.decode()]
                commands.append(command)
                if command in ("query", "abort", "close"):
                    response.update(report=[{"opType": "read", "sampleCount": 2, "byteCount": 64}],
                                    driverLog="secret", state="ACCOMPLISHED", version=1, running=False)
                if doc.get("name") == "mixed" and command == "query":
                    if mode == "cancel":
                        response["running"] = True
                        ready.set()
                    if mode == "fail":
                        response.update(succ=False, code=500, error="secret")
            body = json.dumps(response).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            try:
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                if command not in ("query", "close") or mode == "success":
                    raise
                print(f"Controller cancelled an in-flight {command} during {mode}")

    workload = work/"workflow.xml"
    workload.write_text(WORKLOAD.replace('name="read" workers="2"', 'name="read" workers="3"').replace(
        '<workstage name="cleanup">',
        '<workstage name="settle" closuredelay="1"><work type="delay"/></workstage><workstage name="cleanup">'))
    command = [CLI, "run-cosbench", workload, "--endpoint", "http://localhost:9000", "--output", work/"runs"]
    with ExitStack() as stack:
        for _ in range(2):
            server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Driver))
            Thread(target=server.serve_forever, daemon=True).start()
            stack.callback(server.shutdown)
            command.extend(["--driver", f"http://127.0.0.1:{server.server_port}/driver"])
        for mode in ("success", "fail", "cancel"):
            missions.clear()
            documents.clear()
            started = time.monotonic()
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
                if mode == "cancel":
                    assert ready.wait(5)
                    process.send_signal(signal.SIGINT)
                out, err = process.communicate(timeout=10)
                assert "secret" not in out+err, (out, err)
                assert process.returncode == {"success": 0, "fail": 1, "cancel": 130}[mode], (mode, out, err)
                assert mode != "success" or time.monotonic() - started >= 1
            path = Path(out.splitlines()[0])
            assert len(list(path.glob("driver-*.json"))) == 5
            assert all("secret" not in p.read_text() for p in path.iterdir())
            assert sorted((doc.get("workers"), doc.get("offset")) for doc, _ in missions.values()
                          if doc.get("name") == "read") == [("1", "2"), ("2", "0")]
            for doc, commands in missions.values():
                if mode != "success" and doc.get("name") in ["mixed", "read"]:
                    without_late_polls = [c for c in commands if c != "query"]
                    assert without_late_polls[-1] in ["abort", "close"], (mode, doc.get("name"), commands)
                else:
                    assert commands == ["login", "launch", "query", "close"], commands
            if mode == "success" and os.environ.get("COSBENCH_REFERENCE_CLI") and os.environ.get("ICEBERG_JAVA"):
                validate_java(work, documents)
        count = len(documents)
        workload.write_text(WORKLOAD.replace('ratio="80"', 'ratio="72"'))
        result = subprocess.run(command, capture_output=True, timeout=5)
        assert result.returncode and not result.stdout and len(documents) == count


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        exercise(Path(work).resolve())
    print("COSBench driver protocol, cancellation and cleanup passed")
