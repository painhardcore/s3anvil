import os
from pathlib import Path
import select
import subprocess
import time


def run_client(command, work, env):
    samples = []
    ticks = os.sysconf("SC_CLK_TCK")
    page_kib = os.sysconf("SC_PAGE_SIZE") // 1024
    start_us = time.time_ns() // 1000
    with (work/"client.stdout").open("w+") as output, subprocess.Popen(
            command, cwd=work, env=env, stdout=output) as client:
        stat = Path(f"/proc/{client.pid}/stat")
        status = stat.with_name("status")
        # ru_maxrss survives exec, so wait4 would report this harness's own memory for a small client.
        peak_rss_kib = 0
        descriptor = os.pidfd_open(client.pid)
        try:
            poll = select.poll()
            poll.register(descriptor, select.POLLIN)
            while not poll.poll(50):
                fields = stat.read_bytes().rsplit(b") ", 1)[1].split()
                if fields[0] != b"Z":
                    samples.append((time.time_ns() // 1000, (int(fields[11]) + int(fields[12])) / ticks,
                                    int(fields[21]) * page_kib))
                    high_water = [line for line in status.read_bytes().splitlines() if line.startswith(b"VmHWM:")]
                    if high_water:
                        peak_rss_kib = int(high_water[0].split()[1])
            _, wait_status, usage = os.wait4(client.pid, 0)
            client.returncode = os.waitstatus_to_exitcode(wait_status)
        finally:
            os.close(descriptor)
        if client.returncode:
            raise subprocess.CalledProcessError(client.returncode, command)
        end_us = time.time_ns() // 1000
        output.seek(0)
        return output.read(), dict(process_start_us=start_us, process_end_us=end_us,
                                   process_cpu_seconds=usage.ru_utime + usage.ru_stime,
                                   peak_rss_kib=peak_rss_kib, resource_samples=samples)


def phase_resources(sample):
    start = sample["phase_start_us"]
    end = start + round(sample["elapsed_s"] * 1_000_000)
    if not sample["process_start_us"] <= start < end <= sample["process_end_us"]:
        raise ValueError("measurement lies outside client lifetime")
    phase = [(at, cpu, rss) for at, cpu, rss in sample["resource_samples"] if start <= at <= end]
    if len(phase) < 2:
        return None
    first, last = phase[0], phase[-1]
    if any(a[0] >= b[0] or a[1] > b[1] for a, b in zip(phase, phase[1:])):
        raise ValueError("nonmonotonic client resource samples")
    return dict(observed_s=(last[0] - first[0]) / 1_000_000,
                cpu_seconds=last[1] - first[1], sampled_peak_rss_kib=max(row[2] for row in phase))
