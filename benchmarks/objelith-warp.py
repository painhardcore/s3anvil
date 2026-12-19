import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import socket
import statistics
import subprocess
import sys
import threading
import time
from urllib.parse import urlencode
from xml.etree import ElementTree

from warp_measure import phase_resources, run_client
from warp_compare import anvil_sample, require, summarize, warp_sample

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from objelith import ROOT, SERVER, with_objelith

parser = argparse.ArgumentParser()
parser.add_argument("--warp", required=True, type=Path)
parser.add_argument("--out", required=True, type=Path)
client = parser.add_mutually_exclusive_group()
client.add_argument("--anvil", type=Path, default=ROOT/"target/release/s3anvil")
client.add_argument("--build-release", action="store_true", help="build the locked workspace and capture its build settings")
parser.add_argument("--pairs", type=int, default=5)
parser.add_argument("--concurrency", type=int, default=4)
parser.add_argument("--rate", type=int, help="match delivered GET/s, report client-specific latency clocks separately")
parser.add_argument("--get-objects", type=int, default=10000, help="number of seeded keys in the small GET workloads")
parser.add_argument("--verify-get", action="store_true", help="verify seeded s3anvil GETs and suppress unequal Warp ratios")
parser.add_argument("--match-duration", action="store_true",
                    help="compatibility flag, matching durations and fresh PUT keys are always enabled")
parser.add_argument("--duration", type=int, default=20, help="measurement seconds per client")
parser.add_argument("--warmup", type=int, help="seconds for each unmeasured warm-up run")
parser.add_argument("--live-keys", type=int, default=1000000, help="mixed object limit, or 0 to inspect the older overwrite mix")
parser.add_argument("--only", action="append", help="workload name, repeatable")
parser.add_argument("--isolate-server", action="store_true")
args = parser.parse_args()
warp = args.warp.resolve()
anvil = args.anvil.resolve()
cpus = sorted(os.sched_getaffinity(0))
if args.isolate_server and len(cpus) < 2:
    parser.error("--isolate-server needs at least two CPUs")
server_cpus = ",".join(map(str, cpus[1:])) if args.isolate_server else None
MiB = 1024 * 1024
# Warp refuses a mixed run unless it seeds more objects than workers.
MIXED_OBJECTS = max(2000, 2 * args.concurrency)
LARGE_OBJECTS = 64
WORKLOADS = {
    "get-4KiB": dict(size=4096, objects=args.get_objects,
                     warp=["get", "--obj.size=4KiB", f"--objects={args.get_objects}", "--list-existing"],
                     anvil=["bench", "get", "{run}"]),
    "get-64KiB": dict(size=64 * 1024, objects=args.get_objects,
                      warp=["get", "--obj.size=64KiB", f"--objects={args.get_objects}", "--list-existing"],
                      anvil=["bench", "get", "{run}"]),
    "get-8MiB": dict(size=8 * MiB, objects=LARGE_OBJECTS,
                     warp=["get", "--obj.size=8MiB", f"--objects={LARGE_OBJECTS}", "--list-existing"],
                     anvil=["bench", "get", "{run}"]),
    "put-64KiB": dict(size=64 * 1024, objects=0,
                      warp=["put", "--obj.size=64KiB"],
                      anvil=["bench", "put", "--objects", "6000", "--size", str(64 * 1024)]),
    "mixed-64KiB": dict(size=64 * 1024, objects=MIXED_OBJECTS,
                        warp=["mixed", "--obj.size=64KiB", f"--objects={MIXED_OBJECTS}", "--get-distrib=45",
                              "--stat-distrib=30", "--put-distrib=15", "--delete-distrib=10"],
                        anvil=["bench", "mixed", "{run}", "--size-only", "--mix", "get=45,stat=30,put=15,delete=10"]),
    "multipart-64MiB": dict(size=64 * MiB, objects=0,
                            warp=["multipart-put", "--parts=8", "--part.size=8MiB", "--part.concurrent=1", "--checksum=CRC32"],
                            anvil=["bench", "multipart-put", "--objects", "8", "--size", str(64 * MiB)]),
}


def loopback_ceiling(seconds=1.0):
    server = socket.create_server(("127.0.0.1", 0))
    received = []

    def sink():
        conn, _ = server.accept()
        total = 0
        while chunk := conn.recv(4 * MiB):
            total += len(chunk)
        received.append(total)

    reader = threading.Thread(target=sink)
    reader.start()
    block = b"\0" * (4 * MiB)
    with socket.create_connection(server.getsockname()) as client:
        start = time.monotonic()
        while time.monotonic() - start < seconds:
            client.sendall(block)
        elapsed = time.monotonic() - start
    reader.join()
    server.close()
    return received[0] / elapsed


def startup(command):
    walls = []
    for _ in range(5):
        start = time.monotonic()
        subprocess.run(command, check=True, capture_output=True)
        walls.append(time.monotonic() - start)
    return statistics.median(walls)


def measure(work, endpoint, env, name, tool, duration):
    w = WORKLOADS[name]
    bucket = name.lower()
    url = f"{endpoint}/{bucket}"
    env.update(WARP_HOST=endpoint.removeprefix("http://"), WARP_ACCESS_KEY="anvil",
               WARP_SECRET_KEY="objelith-secret", GOMAXPROCS="1", AWS_REQUEST_CHECKSUM_CALCULATION="when_supported")

    def run(*cmd):
        return subprocess.check_output(cmd, cwd=work, env=env, text=True)

    def s3(*cmd):
        return subprocess.check_output(["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3",
                                        "--user", "anvil:objelith-secret", *cmd])

    def inventory():
        count = 0
        query = {"list-type": 2}
        while True:
            page = ElementTree.fromstring(s3(f"{url}?{urlencode(query)}"))
            for entry in page.findall("./{*}Contents"):
                require(int(entry.findtext("{*}Size")) == w["size"], "unexpected object size")
                count += 1
            if page.findtext("{*}IsTruncated") != "true":
                return count
            token = page.findtext("{*}NextContinuationToken")
            require(token and token != query.get("continuation-token"), "listing did not advance")
            query["continuation-token"] = token

    setup_start = time.monotonic()
    s3("-X", "PUT", url)
    target = ["--endpoint", endpoint, "--bucket", bucket, "--output", str(work/"runs")]
    dataset = None
    seed = None
    get = w["warp"][0] == "get"
    if w["objects"] and (tool == "anvil" or get):
        seed = [str(anvil), "bench", "put", *target, "--objects", str(w["objects"]), "--size", str(w["size"])]
        dataset = run(*seed).splitlines()[0]
    setup_s = time.monotonic() - setup_start
    timed = ["taskset", "-c", str(cpus[0]), str(warp if tool == "warp" else anvil)]
    multipart = name == "multipart-64MiB"
    mixed = w["warp"][0] == "mixed"
    part_size = 8 * MiB if multipart else None
    lifecycle = "fresh"
    if get:
        lifecycle = "working-set" if w["objects"] > 1 else "hot"
    if mixed:
        lifecycle = "growing" if tool == "warp" or args.live_keys else "overwrite"
    if tool == "warp":
        command = [*w["warp"], f"--bucket={bucket}", "--lookup=path",
                   f"--concurrent={args.concurrency}", "--region=us-east-1", f"--duration={duration}s",
                   "--benchdata=sample", "--no-color", "--noclear"]
        if args.rate:
            command.append(f"--rps-limit={args.rate}")
    else:
        command = [part.replace("{run}", dataset or "") for part in w["anvil"]]
        if get:
            if not args.verify_get:
                command.append("--size-only")
            if w["objects"] > 1:
                command += ["--key-order", "random"]
        if dataset is None:
            command += [*target, "--fresh-keys"]
        if mixed and args.live_keys:
            command += ["--live-keys", str(args.live_keys)]
        command += ["--duration", str(duration), "--concurrency", str(args.concurrency)]
        if args.rate:
            command += ["--rate", str(args.rate)]
    load_average = os.getloadavg()
    stdout, resources = run_client([*timed, *command], work, env)
    inventory_start = time.monotonic()
    objects = inventory()
    inventory_s = time.monotonic() - inventory_start
    if tool == "warp":
        data = json.loads(run("zstdcat", "sample.json.zst"))
        sample = warp_sample(data, w["size"], objects, part_size)
        phase_start = round(datetime.fromisoformat(data["total"]["start_time"]).timestamp() * 1_000_000)
    else:
        data = json.loads(stdout.splitlines()[-1])
        sample = anvil_sample(data, w["size"])
        phase_start = data["phase_start_unix_us"]
        require(sample["elapsed_s"] >= duration, "short s3anvil measurement")
        if dataset is None:
            require(objects == sample["successful"], "PUT inventory mismatch")
    if get:
        require(objects == w["objects"], "GET working set changed")
    if lifecycle == "growing":
        puts = sample["latency"].get("PUT", {}).get("successful", 0)
        deletes = sample["latency"].get("DELETE", {}).get("successful", 0)
        expected = w["objects"] + puts - deletes
        if tool == "anvil":
            expected += w["objects"]
        require(objects == expected, f"{tool} mixed inventory mismatch: {objects} vs {expected}")
    sample["final_objects"] = objects

    def portable(argv):
        return ["<run>" if dataset and arg == dataset else
                arg.replace(str(work), "<work>").replace(endpoint, "<endpoint>") for arg in argv]

    flags = portable(command)
    sample.update(resources, phase_start_us=phase_start, external_setup_s=setup_s,
                  inventory_s=inventory_s, load_average=load_average,
                  client_command=portable([*timed, *command]), seed_command=portable(seed) if seed else None)
    sample["phase_resources"] = phase_resources(sample)
    operations = {"GET": 45, "STAT": 30, "PUT": 15, "DELETE": 10} if mixed else {w["warp"][0].upper(): 1}
    settings = dict(
        workload=name, size=w["size"], initial_objects=w["objects"], key_lifecycle=lifecycle,
        operations=operations,
        unit="object" if multipart else "request", part_size=part_size,
        part_concurrency=1 if multipart else None, verification="length" if w["objects"] else None,
        signing="SigV4", checksum="CRC32" if multipart else None, tls=False,
        payload="pseudorandom", concurrency=args.concurrency, rate=args.rate or "closed-loop",
        duration_s=duration, warmup_s=args.warmup)
    settings.update(window="measured", size_distribution="fixed", retry_override=None,
                    selection="weighted" if mixed else lifecycle)
    if args.rate:
        settings["latency_origin"] = "scheduled arrival" if tool == "anvil" else "after limiter"
    if lifecycle == "working-set":
        settings["selection"] = "uniform random"
    if get and args.verify_get and tool == "anvil":
        settings["verification"] = "seeded payload"
    return sample, flags, settings


def benchmark():
    samples, warmups, commands, settings = [], [], {}, {}
    digests = {}
    for name, binary in {"anvil": anvil, "warp": warp, "objelith": SERVER}.items():
        with binary.open("rb") as source:
            digests[name] = hashlib.file_digest(source, "sha256").hexdigest()
    machine = platform.uname()._asdict()
    machine.pop("node")
    report = dict(machine=machine, cpu=cpus[0], server_cpus=server_cpus, nproc=os.cpu_count(),
                  load_average=os.getloadavg(), allowed_cpus=cpus,
                  network=dict(transport="HTTP", interface="lo", host="127.0.0.1",
                               mtu=int(Path("/sys/class/net/lo/mtu").read_text())),
                  server=dict(command=(["taskset", "-c", server_cpus] if server_cpus else []) +
                              [str(SERVER), "<work>/disk"], listen="127.0.0.1:<port>", tls=False),
                  cpu_model=next((l.split(":", 1)[1].strip() for l in Path("/proc/cpuinfo").read_text().splitlines()
                                  if l.startswith("model name")), ""),
                  warp_feature_reference="32cbf589232895b10a3ba3d5113898efcea6f17d",
                  warp=subprocess.check_output([warp, "--version"], text=True).strip(),
                  rust=subprocess.check_output(["rustc", "-V"], text=True).strip(),
                  objelith=str(SERVER), binary_bytes=dict(anvil=anvil.stat().st_size, warp=warp.stat().st_size),
                  sha256=digests, startup_s=dict(anvil=startup([anvil, "--version"]), warp=startup([warp, "--version"])),
                  loopback_bytes_s=loopback_ceiling(), flags=commands, settings=settings,
                  build={"anvil_path": str(anvil), "profile": "release" if args.build_release else None,
                         "command": build_command, "features": "default" if args.build_release else None,
                         "allocator": "system" if args.build_release else None,
                         "workspace_lock_sha256": hashlib.sha256((ROOT/"Cargo.lock").read_bytes()).hexdigest()},
                  warmup="one separate unmeasured process per tool and workload",
                  resource_scope="wait4 CPU and last sampled VmHWM for whole client, /proc samples inside client-reported phase",
                  resource_sample_fields=["unix_us", "cpu_seconds", "rss_kib"], resource_interval_ms=50,
                  warmup_samples=warmups,
                  isolation="fresh Objelith process and data directory for each client sample",
                  retries={"anvil": "disabled", "warp": "client default, attempts unavailable"},
                  environment={"GOMAXPROCS": "1", "AWS_REQUEST_CHECKSUM_CALCULATION": "when_supported"},
                  requested_pairs=args.pairs, workloads=args.only or list(WORKLOADS), samples=samples)

    for name in WORKLOADS:
        if args.only and name not in args.only:
            continue
        for pair in range(args.pairs + 1):
            duration = args.duration if pair else args.warmup
            for tool in (["warp", "anvil"] if pair % 2 == 0 else ["anvil", "warp"]):
                started = time.monotonic()
                sample, flags, config = with_objelith(
                    lambda *env: measure(*env, name, tool, duration), server_cpus=server_cpus)
                sample["trial_wall_s"] = time.monotonic() - started
                if pair:
                    commands.setdefault(name, {})[tool] = flags
                    settings.setdefault(name, {})[tool] = config
                    samples.append(dict(workload=name, tool=tool, pair=pair, **sample))
                else:
                    warmups.append(dict(workload=name, tool=tool, **sample))
            if pair:
                report["summary"] = summarize(samples, settings)
                report["complete"] = False
                partial = args.out.with_suffix(".partial.json")
                partial.write_text(json.dumps(report, indent=2) + "\n")
        entry = report["summary"][name]
        print(name, json.dumps(entry.get("anvil_vs_warp", entry.get("incompatible"))), flush=True)
    report["complete"] = True
    partial.write_text(json.dumps(report, indent=2) + "\n")
    partial.replace(args.out)


if args.rate is not None and (args.rate < 1 or not args.only or any(not name.startswith("get-") for name in args.only)):
    parser.error("--rate requires a positive rate and --only with GET workloads")
if args.get_objects < 1:
    parser.error("--get-objects must be positive")
if args.warmup is None:
    args.warmup = args.duration
if not 1 <= args.warmup <= 86400 or not 1 <= args.duration <= 86400:
    parser.error("warmup and duration must be in 1..86400 seconds")
if args.pairs < 1:
    parser.error("--pairs must be at least one")
if args.live_keys < 0 or (not args.live_keys and (not args.only or "mixed-64KiB" in args.only)):
    parser.error("mixed requires a positive --live-keys budget")
if not 1 <= args.concurrency <= 4096:
    parser.error("--concurrency must be 1..4096")
if unknown := set(args.only or []) - WORKLOADS.keys():
    parser.error(f"unknown workloads: {', '.join(sorted(unknown))}")
if args.out.exists() or args.out.with_suffix(".partial.json").exists():
    parser.error("choose a new output path")
build_command = None
if args.build_release:
    build_command = ["cargo", "build", "--locked", "--release", "--target-dir", "target"]
    subprocess.run(build_command, cwd=ROOT, check=True)
benchmark()
