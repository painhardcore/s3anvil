import json
import socket
import subprocess
from contextlib import contextmanager

from objelith import CLI


@contextmanager
def receiver(*options):
    with subprocess.Popen([CLI, "netbench", "receive", "127.0.0.1:0", "--timeout-s", "5", *options],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            address = json.loads(process.stdout.readline())["listening"]
            yield process, address
        finally:
            if process.poll() is None:
                process.kill()


def send(address, *options):
    return subprocess.run([CLI, "netbench", "send", address, "--timeout-s", "5", *options],
                          capture_output=True, text=True, timeout=8)


def exercise():
    options = ["--connections", "3", "--bytes", "65537"]
    with receiver(*options) as (server, address):
        client = send(address, *options)
        assert not client.returncode, client
        output, error = server.communicate(timeout=6)
        assert not server.returncode, error
        for role, result in [("send", client.stdout), ("receive", output)]:
            data = json.loads(result)
            assert data["role"] == role and data["transport"] == "tcp"
            assert data["connections"] == 3 and data["bytes"] == 3 * 65537
            assert data["peer"] == data["local"] == "127.0.0.1"
            assert data["elapsed_s"] > 0 and data["bytes_per_second"] > 0

    with receiver("--bytes", "5") as (server, address):
        client = send(address, "--bytes", "4")
        assert client.returncode and "incompatible" in client.stderr and not client.stdout
        output, error = server.communicate(timeout=6)
        assert server.returncode and "incompatible" in error and not output

    with receiver("--bytes", "5") as (server, address):
        with socket.create_connection(("127.0.0.1", int(address.split(":")[1])), timeout=3) as sock:
            hello = b"s3anvil-tcp/1" + (1).to_bytes(2, "big") + (5).to_bytes(8, "big")
            sock.sendall(hello + b"oops")
            sock.shutdown(socket.SHUT_WR)
            assert sock.recv(len(hello), socket.MSG_WAITALL) == hello
        output, error = server.communicate(timeout=6)
        assert server.returncode and "received 4 bytes, expected 5" in error and not output

    result = send("127.0.0.1:1", "--bytes", str(2**63), "--connections", "2")
    assert result.returncode and "overflow" in result.stderr and not result.stdout


if __name__ == "__main__":
    exercise()
    print("TCP byte counts, transfer bounds and peer failures passed")
