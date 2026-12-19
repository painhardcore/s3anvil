import json
import os
from pathlib import Path
import shlex
import shutil
import socket
import subprocess
import time

from objelith import CLI, port, stop_server, with_objelith


def exercise(work, endpoint, env):
    host = "127.0.0.1"
    listen = port()
    sshd = shutil.which("sshd")
    ssh = shutil.which("ssh")
    if not sshd or not ssh:
        raise RuntimeError("OpenSSH client and server are required for the SSH agent test")
    for name in ("host", "agent"):
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", work/name], check=True)

    def script(name, command):
        path = work/name
        path.write_text("#!/bin/sh\n" + command + "\n")
        path.chmod(0o700)

    script("forced", 'case "$SSH_ORIGINAL_COMMAND" in\n'
           '  "s3anvil agent") mode=agent ;;\n'
           '  "s3anvil upload-agent") mode=upload-agent ;;\n'
           '  *) exit 2 ;;\n'
           'esac\n'
           "exec env AWS_ACCESS_KEY_ID=anvil AWS_SECRET_ACCESS_KEY=objelith-secret "
           "AWS_EC2_METADATA_DISABLED=true AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true "
           + shlex.quote(str(CLI)) + ' "$mode"')
    (work/"known_hosts").write_text(f"[{host}]:{listen} " + (work/"host.pub").read_text())
    user = os.environ.get("USER", "root")
    config = work/"ssh_config"
    config.write_text(f"""Host steady-agent
    HostName {host}
    Port {listen}
    User {user}
    IdentityFile "{work/'agent'}"
    IdentitiesOnly yes
    UserKnownHostsFile "{work/'known_hosts'}"
    GlobalKnownHostsFile /dev/null
""")
    script("ssh", "exec " + shlex.quote(ssh) + " -F " + shlex.quote(str(config)) + ' "$@"')
    server_config = work/"sshd_config"
    server_config.write_text(f"""ListenAddress {host}
Port {listen}
HostKey "{work/'host'}"
PidFile "{work/'sshd.pid'}"
AuthorizedKeysFile "{work/'agent.pub'}"
PasswordAuthentication no
UsePAM yes
KbdInteractiveAuthentication no
AuthenticationMethods publickey
StrictModes no
PermitRootLogin prohibit-password
AllowUsers {user}
DisableForwarding yes
ForceCommand {shlex.quote(str(work/'forced'))}
""")
    log_path = work/"sshd.log"
    with log_path.open("w+") as log:
        server = subprocess.Popen([sshd, "-D", "-e", "-f", server_config], stdout=log, stderr=log)
        try:
            for _ in range(50):
                if server.poll() is not None:
                    raise RuntimeError(log_path.read_text())
                try:
                    with socket.create_connection((host, listen), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError("sshd did not listen on loopback")
            subprocess.run(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user",
                            "anvil:objelith-secret", "-X", "PUT", endpoint+"/ssh-agents"], check=True)
            run = Path(subprocess.check_output([CLI, "bench", "put", "--bucket", "ssh-agents", "--endpoint",
                       endpoint, "--output", work/"runs", "--objects", "9"], env=env, text=True).splitlines()[0])
            ssh_env = dict(env, PATH=str(work)+os.pathsep+env["PATH"])
            result = json.loads(subprocess.check_output([
                CLI, "distributed", "get", run, "--agent", "steady-agent", "--agent", "local", "--trace", "--ttfb",
                "--duration", "8", "--rate", "24", "--autoterm", "--autoterm-window", "2",
                "--autoterm-tolerance", "50", "--concurrency", "3",
                "--max-start-skew-ms", "5000",
            ], env=ssh_env, text=True, timeout=30))
            assert 0 <= result["agent_start_spread_us"] <= 5_000_000, result
            assert result["stable"] and not result["interrupted"] and 2 <= result["elapsed_s"] < 8, result
            assert result["ttfb"]["samples"] == result["successful"] > 0, result
            assert result["scheduled"] == result["completed"] + result["missed"], result
            files = list(run.glob(f"trace-{result['trace_id']}-*.tsv.zst"))
            assert len(files) == 3, files
            indices = [int(row.split("\t", 1)[0]) for path in files
                       for row in subprocess.check_output(["zstdcat", path], text=True).splitlines()[1:]]
            assert len(indices) == len(set(indices)) == result["completed"], result
            joined, summary = subprocess.check_output([
                CLI, "shared-upload", run, "--size", "10485797", "--part-size", "5242880",
                "--agent", "steady-agent", "--agent", "local", "--part-concurrency", "2",
            ], env=ssh_env, text=True, timeout=30).splitlines()
            report = json.loads(summary)
            assert report["verified_bytes"] == 10485797 and report["agents"][0]["part_numbers"] == [1, 3]
            assert json.loads(subprocess.check_output([CLI, "test", joined], env=env))["successful"] == 1
            for path in (joined, run):
                subprocess.run([CLI, "clean", path], env=env, check=True, timeout=15)
        finally:
            stop_server(server)


if __name__ == "__main__":
    with_objelith(exercise)
    print("SSH agent start spread, shared upload, first-byte timing and trace transfer passed")
