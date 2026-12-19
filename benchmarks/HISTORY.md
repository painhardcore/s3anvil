# Benchmark history

Engineering notes from development: paired runs, experiments and the changes they led to. Most used short windows and a single hot key, so use the [published benchmarks](../docs/src/content/docs/project/benchmarks.mdx) for comparisons.

## One-key release check, 2026-12-18

Five alternating pairs per row compare s3anvil 1.0.0 with Warp v1.8.2 on Objelith 1.0.1. Each tool ran a separate five-second warm-up, then five seconds per measurement. Clients took turns on CPU 0 of a four-core AMD EPYC 7543 virtual machine. Objelith ran on CPUs 1–3 with a fresh process and data directory for each sample. Transport was HTTP over loopback with SigV4. No recorded run had an error. The s3anvil binary was built on 2026-12-18, before the final refactoring of the 1.0.0 source, and the trials were not repeated. Raw samples, commands and binary hashes are saved for [1](../benchmarks/objelith-warp-1.0.0-workers1.json), [4](../benchmarks/objelith-warp-1.0.0-workers4.json), [16](../benchmarks/objelith-warp-1.0.0-workers16.json) and [64](../benchmarks/objelith-warp-1.0.0-workers64.json) workers.

Rates are medians of completed operations per second. Ratios are medians of the five s3anvil/Warp pairs, with the lowest and highest pair in parentheses. CPU is per successful operation. CPU and peak RSS cover the whole client process.

| Workers | Workload | s3anvil ops/s | Warp ops/s | Throughput (range) | CPU/op | Peak RSS |
|---:|---|---:|---:|---:|---:|---:|
| 1 | 4 KiB GET, one key | 6,917 | 3,817 | 1.94× (1.79–2.36) | 25% | 15% |
| 1 | 4 KiB PUT | 692 | 584 | 1.18× (1.09–1.41) | 24% | 27% |
| 1 | 1 MiB mixed, 90% GET | 355 | 354 | 1.05× (0.83–1.32) | 53% | 35% |
| 1 | 4 KiB churn | 1,316 | 1,316 | 0.92× (0.83–1.22) | 65% | 26% |
| 1 | 64 MiB multipart PUT | 3.3 | 3.2 | 1.03× (0.91–1.08) | 71% | 32% |
| 4 | 4 KiB GET, one key | 19,989 | 6,013 | 3.41× (2.39–3.65) | 22% | 12% |
| 4 | 4 KiB PUT | 1,477 | 1,483 | 1.02× (0.90–1.15) | 29% | 22% |
| 4 | 1 MiB mixed, 90% GET | 1,061 | 829 | 1.24× (1.21–1.28) | 50% | 33% |
| 4 | 4 KiB churn | 3,125 | 2,844 | 1.10× (0.91–1.14) | 58% | 21% |
| 4 | 64 MiB multipart PUT | 7.4 | 7.2 | 1.03× (0.92–1.20) | 80% | 31% |
| 16 | 4 KiB GET, one key | 30,241 | 6,182 | 4.92× (4.70–6.59) | 17% | 12% |
| 16 | 4 KiB PUT | 4,209 | 2,939 | 1.52× (1.16–2.02) | 21% | 15% |
| 16 | 1 MiB mixed, 90% GET | 1,623 | 1,136 | 1.37× (1.20–1.57) | 51% | 42% |
| 16 | 4 KiB churn | 8,906 | 4,915 | 1.90× (1.40–2.07) | 40% | 19% |
| 16 | 64 MiB multipart PUT | 7.8 | 8.1 | 0.94× (0.91–1.01) | 101% | 33% |
| 64 | 4 KiB GET, one key | 33,448 | 5,955 | 5.76× (5.18–5.88) | 15% | 16% |
| 64 | 4 KiB PUT | 9,118 | 3,634 | 2.71× (2.40–2.79) | 18% | 18% |
| 64 | 1 MiB mixed, 90% GET | 1,629 | 1,219 | 1.33× (1.23–1.57) | 50% | 81% |
| 64 | 4 KiB churn | 13,252 | 5,580 | 2.43× (2.24–2.51) | 36% | 27% |

A range that crosses 1 does not show a throughput difference. That covers multipart at every worker count, churn at one and four workers, PUT at four workers and the mixed workload at one worker. The 64-worker run skips multipart.

Where s3anvil did worse or only matched Warp:

- Mixed PUT p99 at 64 workers was 1.37× Warp's (1.27–2.01). Peak RSS in the same run was 81% of Warp's.
- Churn DELETE p99 with one worker was 1.18× Warp's (1.07–1.36).
- Multipart CPU per object at 16 workers equalled Warp's.
- No workload reached 10× throughput or one tenth of Warp's CPU per operation. Hot-key GET came closest, at 5.76× and 15% with 64 workers. At that load the client used about 97% of its core.

The next runs change the GET workload. The benchmark script withholds ratios because the tools do not do equal work. Warp checks only the length here, and it chooses keys differently.

| Workload | Workers | s3anvil GET/s (range) | Warp GET/s (range) | Difference |
|---|---:|---:|---:|---|
| One key, every byte verified by s3anvil | [4](../benchmarks/objelith-warp-1.0.0-verified4.json) | 17,980 (14,297–19,667) | 6,249 (5,479–6,551) | verification |
| One key, every byte verified by s3anvil | [64](../benchmarks/objelith-warp-1.0.0-verified64.json) | 32,847 (31,172–34,664) | 6,262 (5,764–6,361) | verification |
| 20,000 keys, 80 MB | [4](../benchmarks/objelith-warp-1.0.0-workingset4.json) | 17,286 (15,802–19,332) | 6,220 (5,924–6,491) | selection |
| 20,000 keys, 80 MB | [64](../benchmarks/objelith-warp-1.0.0-workingset64.json) | 30,872 (29,263–31,753) | 6,313 (5,830–6,430) | selection |

Client and server shared one host, so these numbers do not predict results over a network.

Peak RSS in these captures is the kernel's per-process high-water mark, sampled every 50 ms. Earlier captures used `wait4`, which can also count memory of the process that launched the client. Treat their RSS values as upper bounds.

## Matched load at 500 GET/s

[Five alternating pairs](../benchmarks/objelith-warp-500rps.json) used one 4 KiB key, length checks, SigV4 over HTTP, 32 workers, a five-second warm-up and 15 seconds per measurement. The binary includes Warp YAML and shared multipart reads. Each sample ran the client on CPU 0 with a fresh Objelith process on CPUs 1–3. The reducer requires each delivered rate to be within 1% of target. Whole-process CPU and peak RSS include client initialization and exclude external inventory checks.

| Median | s3anvil | Warp | Paired s3anvil/Warp (range) |
|---|---:|---:|---:|
| Successful GET/s | 499.96 | 502.09 | 99.57% (99.57–99.58%) |
| CPU µs/success | 140.00 | 406.32 | 34.81% (33.26–37.03%) |
| Peak RSS KiB | 21,228 | 89,372 | 23.72% (23.15–24.03%) |

Neither resource ratio met the 10% goal. The 16-worker attempt ended with an incomplete s3anvil sample in pair five and is excluded. Its diagnostic did not distinguish a missed arrival from another incomplete result. The benchmark script now prints individual counters when it rejects a sample. The recorded 32-worker ratios apply only to that concurrency.

The clients time different intervals under pacing. s3anvil includes queue delay from the intended arrival, while [Warp starts after its limiter](https://github.com/minio/warp/blob/v1.8.2/pkg/bench/get.go#L250-L283). Warp emitted two latency segments per trial. The artifact retains the segment statistics and omits combined quantiles and latency ratios.

## Worker count and host contention

Five alternating pairs per row used a single 4 KiB key, length checks, HTTP, SigV4 and a closed loop. Each tool ran a separate five-second warm-up before the five-second measurement. Both clients used CPU 0 in turn. Objelith used CPUs 1–3 on the same host. The links contain raw samples, binary hashes and settings for the build before trace replay.

| Workers and evidence | s3anvil GET/s | Warp GET/s | Paired speedup (range) | CPU/success relative to Warp | Peak RSS relative to Warp |
|---|---:|---:|---:|---:|---:|
| [1](../benchmarks/objelith-warp-workers1.json) | 7,616 | 3,589 | 2.02× (1.98–2.18) | 22.2% | 14.0% |
| [4](../benchmarks/objelith-warp-workers4.json) | 24,908 | 6,617 | 3.73× (3.36–4.04) | 20.6% | 10.0% |
| [64, contended](../benchmarks/objelith-warp-workers64-contended.json) | 28,266 | 6,426 | 4.34× (4.11–5.79) | 18.0% | 14.7% |
| [64, quieter rerun](../benchmarks/objelith-warp-workers64.json) | 37,437 | 6,350 | 5.86× (5.69–6.06) | 15.5% | 14.8% |

Rates are per-tool medians. Ratios are medians of within-pair ratios. CPU and RSS include process setup and shutdown. An unrelated compiler used a server core during part of the first 64-worker trial. The rerun used identical binaries. [Independent profiling](../benchmarks/objelith-workers-profile.json) measured the client using about 97% of its core at 64 workers. Adding workers up to 128 did not improve throughput. These samples cover short local runs at different offered loads. They do not establish matched-load latency or a 10× throughput improvement.

A [64-key verified trial](../benchmarks/objelith-warp-working-set.json) exercises comparison rejection. Key selection and verification differ, so the reducer returns no ratios. Recompute any comparison with `python3 benchmarks/warp_compare.py FILE.json`.

## Removing request copies on hot GETs

[Profiling before](../benchmarks/objelith-pre-pin-profile.json) showed the client using 98.8% of one core at 64 workers. The release worker copied a 66,768-byte future twice per request. Pinning the future in place removed those copies from the generated code. [Profiling after](../benchmarks/objelith-post-pin-profile.json) measured 23.7 µs of client CPU per GET at 64 workers. The symbol samples used the busiest concurrency in each sweep, 64 before and 128 after. Use the paired measurements for effect size.

Five alternating three-second pairs used one 4 KiB key over HTTP, 64 workers on CPU 0 and Objelith on CPUs 1–3. Each ratio is the median of individual candidate/baseline ratios. The p99 ratio exceeded 1 in one pair in each test.

| Read mode | Before ops/s | After ops/s | Throughput ratio (range) | CPU/success | Peak RSS |
|---|---:|---:|---:|---:|---:|
| [Size only](../benchmarks/objelith-pinned-request-get.json) | 35,581 | 39,852 | 1.10× (1.07–1.19) | 89.2% | 85.2% |
| [Verified](../benchmarks/objelith-pinned-request-verified-get.json) | 33,594 | 39,800 | 1.22× (1.09–1.28) | 81.9% | 86.9% |

[Five separate five-second pairs against Warp](../benchmarks/objelith-warp-pinned-get.json) measured 39,516 vs 6,519 ops/s with size-only reads. The median throughput ratio was 6.08× (5.79–6.19), CPU per success 14.9% and peak RSS 14.0%. These are closed-loop loopback results for one key. The next comparison needs many keys to isolate signature reuse.

Reproduce the CPU sweep on Linux with `OBJELITH_BIN=/path/to/objelith python3 benchmarks/profile-get.py --out target/get-profile.json`. This uses the release client, perf counters and userspace cycle samples. Use `--anvil PATH` to select another build.

## Five paired workloads with live mixed keys

[Raw samples, commands and binary hashes](../benchmarks/objelith-warp-live.json) cover five alternating pairs per workload. All 50 measured processes completed without a recorded error. Both clients used four workers on CPU 0. Objelith ran on CPUs 1–3 with a fresh process and data directory for each sample. The benchmark script ran an unmeasured pair first, then used five-second windows and allowed in-flight requests to drain. The host was shared, and the GET pairs ranged from 1.52× to 5.53×.

The two rate columns show medians across runs. Ratios are the median of the five individual s3anvil/Warp ratios. The range shows the smallest and largest paired throughput ratio. Resource measurements cover the whole client process, including any setup and final inventory work inside that process.

| Workload | s3anvil ops/s | Warp ops/s | Paired throughput (range) | CPU/success | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 KiB GET, one key | 11,442 | 2,685 | 4.26× (1.52–5.53) | 19.2% | 15.6% |
| 4 KiB PUT, new keys | 1,525 | 1,104 | 1.32× (0.88–1.60) | 18.4% | 18.4% |
| 1 MiB mixed, 90% GET and 10% PUT | 1,068 | 673 | 1.56× (1.10–1.77) | 45.4% | 27.4% |
| 4 KiB churn, 60% GET, 20% PUT and 20% DELETE | 3,492 | 3,035 | 1.17× (0.71–1.44) | 43.8% | 15.8% |
| 64 MiB multipart PUT, eight serial parts | 7.59 | 7.97 | 0.91× (0.83–0.99) | 103.9% | 24.4% |

The live mixes grow or replace the active set on both clients. The benchmark script checks the final object count and sizes against the measured mutations. s3anvil also retains its original seed dataset outside the active pool. The clients have different scheduling algorithms and Warp's internal retry attempts are unavailable. These closed-loop rates do not establish matched-load latency or client saturation. The median paired ratio for churn PUT p99 was 1.58×, with a 0.54–1.77 range. Nothing here met the goals of 10× throughput and 10% of the CPU and RSS.

The capture compares per-operation latency for GET, PUT and DELETE only when both sides expose that metric. Multipart throughput counts completed objects. Warp reports part latency and s3anvil reports object latency, so no ratio is computed for those quantiles. The measured clients took 5.8 and 175.0 ms respectively for `--version` and occupied 35.7 and 77.3 MB on disk.

Run the benchmark script with a fresh output filename and enough space for one client sample. It saves completed pairs in a sibling `.partial.json` until every workload completes. The second command checks the saved summary using the raw samples. Use `--only mixed-1MiB --live-keys 0` to check the earlier overwrite mode. The script reports the different key lifecycles and withholds ratios for that case.

```sh
TMPDIR="$PWD/target" OBJELITH_BIN=/path/to/objelith \
  python3 benchmarks/objelith-warp.py --build-release --warp /path/to/warp --isolate-server \
  --concurrency 4 --warmup 5 --duration 5 --pairs 5 --out target/paired.json
python3 benchmarks/warp_compare.py target/paired.json
```

The default smoke comparison uses five seconds per client. Set `--warmup` and `--duration` to choose longer windows. Both tools use the same settings. The warm-up uses a separate client and server process per tool and workload, so it does not preserve a live connection or a populated server cache. The reducer excludes `warmup_samples` from paired results.

New Linux captures include each client's command, any external seed command, the server command, CPU affinity, host load and loopback MTU. Credentials stay in the fixture environment. The command records substitute `<endpoint>`, `<work>` and `<run>` for disposable paths and addresses. Client-reported timestamps delimit the measured interval. External setup and inventory have separate wall times. The full trial also includes server startup and teardown.

Whole-process CPU comes from `wait4` and includes in-process setup and export. Peak RSS is the last sampled `VmHWM`. It also covers setup and export but can miss growth in the final 50 ms. The script also samples `/proc` every 50 ms using a Linux process file descriptor. `phase_resources` reports CPU between the first and last samples inside the measurement window, their time span and the highest observed RSS. Short peaks can fall between samples. Fewer than two samples yield no phase estimate. The reducer rechecks those values against the raw samples and retains whole-process resource ratios for historical comparisons.

## Earlier four-workload release on isolated Objelith CPUs

Against the same Objelith binary used for the pinned Ceph rerun, both clients completed 40 measured runs in total without a recorded error. Each workload used five alternating five-second pairs. The client ran on CPU 0 and Objelith on CPUs 1–3. Parentheses show measured throughput ranges. CPU and RSS percentages divide s3anvil's median by Warp's median. [Samples, flags and build hashes](../benchmarks/objelith-warp-a5dae8c.json)

| Workload | s3anvil ops/s | Warp ops/s | Throughput ratio | CPU per operation | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 KiB GET | 18,114 (11,941–20,202) | 6,378 (6,083–6,655) | 2.84× | 22.4% | 8.4% |
| 4 KiB PUT | 1,818 (1,599–2,005) | 1,612 (1,470–1,670) | 1.13× | 22.4% | 14.3% |
| 1 MiB mixed | 983 (884–1,151) | 810 (782–827) | 1.21× | 44.2% | 18.4% |
| 64 MiB multipart PUT | 6.19 (6.18–7.71) | 6.37 (4.98–7.39) | 0.97× | 70.0% | 52.0% |

Median `--version` startup was 4.9 ms for s3anvil and 136.9 ms for Warp. The measured binaries were 34.7 and 77.3 MB. The 4 KiB GET median p99 was 1.45 ms and 2.69 ms respectively. Mixed latency covers all s3anvil operations and Warp GETs. Multipart latency covers full s3anvil uploads and individual Warp parts. The matched multipart target now requires 4.27 GB/s of payload alone, above the throughput observed in the loopback probes below.

## Earlier isolated comparison

Five alternating five-second pairs per workload pinned each client to CPU 0 and Objelith to CPUs 1–3. All 40 samples completed with zero recorded errors. Parentheses show the measured throughput ranges. CPU and RSS percentages divide s3anvil's median by Warp's median. [Samples, flags and build hashes](../benchmarks/objelith-warp-isolated-all.json)

| Workload | s3anvil ops/s | Warp ops/s | Throughput ratio | CPU per operation | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 KiB GET | 16,752 (16,454–18,526) | 5,787 (5,530–6,322) | 2.89× | 21.9% | 8.9% |
| 4 KiB PUT | 1,448 (1,187–1,652) | 1,380 (1,088–1,426) | 1.05× | 24.4% | 14.3% |
| 1 MiB mixed | 906 (864–981) | 679 (668–706) | 1.33× | 40.8% | 19.3% |
| 64 MiB multipart PUT | 3.82 (3.40–4.15) | 4.78 (2.39–5.39) | 0.80× | 72.8% | 51.5% |

The 4 KiB GET p99 was 1.43 ms for s3anvil and 3.22 ms for Warp. Mixed latency covers all s3anvil operations and Warp GETs. Multipart latency covers full s3anvil uploads and individual Warp parts. Median `--version` startup was 5.1 ms for s3anvil and 174.4 ms for Warp. The measured binaries were 34.6 and 77.3 MB.

Ten times the measured Warp multipart rate would require 3.21 GB/s of payload alone. The original single-connection loopback probe reached 1.50 GB/s. A follow-up used optimized Rust senders and receivers with reusable 1 MiB buffers, the same CPU isolation, and five alternating three-second pairs. One connection reached a median of 1.91 GB/s (1.69–1.95), and four reached 2.67 GB/s (2.45–2.98). The send and receive byte totals agreed in every run. A separate four-connection smoke check reached 3.83 GB/s, so these raw TCP runs leave the sustained S3 transfer ceiling open. [TCP samples](../benchmarks/objelith-tcp-loopback.json)

A second five-pair run measured 1.88 GB/s (1.73–2.00) on one connection and 3.23 GB/s (3.00–3.46) on four. The four-connection median barely covered the 3.21 GB/s payload target before HTTP, request signing, and storage costs. [Repeat TCP samples](../benchmarks/objelith-tcp-loopback-repeat.json)

Run `TMPDIR="$PWD/target" python3 benchmarks/tcp-loopback.py --out results.json` to repeat the transfer probe on a Linux host.

## Runtime thread experiment

An experimental two-thread Tokio build ran five alternating 4 KiB GET pairs with 64 workers. Both clients could use CPUs 0–1, and Objelith ran on CPUs 2–3. The single-thread release reached a median of 28,358 ops/s (23,821–28,828) and 31.31 µs of CPU per operation. The two-thread candidate reached 26,234 ops/s (25,054–29,480) and 36.33 µs per operation. All requests succeeded. The candidate consumed more CPU and throughput ranges overlapped, so the single-thread runtime stays. [Samples and release build hashes](../benchmarks/objelith-runtime-threads.json)

## Five-second comparison across all four workloads

Both clients used five-second windows, four workers, and one pinned logical CPU. Each workload used one warm-up per tool and five alternating measured pairs. The PUT and multipart runs used fresh keys. The fixture independently counted completed writes, and every measured sample recorded zero errors. [Samples, flags and build hashes](../benchmarks/objelith-warp-duration-all.json)

| Workload | s3anvil ops/s | Warp ops/s | Throughput ratio | CPU per operation | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 KiB GET | 17,352 (16,507–17,620) | 6,626 (6,391–7,034) | 2.62× | 23.8% | 7.9% |
| 4 KiB PUT | 2,048 (1,902–2,134) | 1,799 (1,567–2,068) | 1.14× | 20.9% | 12.7% |
| 1 MiB mixed | 1,224 (1,128–1,240) | 899 (881–941) | 1.36× | 38.9% | 17.3% |
| 64 MiB multipart PUT | 7.35 (6.95–7.51) | 7.58 (6.97–7.80) | 0.97× | 74.1% | 57.5% |

Percentages divide the s3anvil median by Warp's median. At 4 KiB the GET p99 was 0.62 ms for s3anvil and 2.30 ms for Warp. The PUT p99 was 4.84 ms and 6.23 ms respectively. The mixed latency samples cover all s3anvil operations and Warp GETs. The multipart samples cover full s3anvil uploads and Warp's individual parts. The shared loopback transfer probe reached 1.75 GB/s. The unstripped s3anvil binary was 33.3 MB and Warp was 77.3 MB. Median `--version` wall times were 3.8 ms and 133 ms.

Run `TMPDIR="$PWD/target" OBJELITH_REMOVE_GRACE_SECS=0 python3 benchmarks/objelith-warp.py --warp PATH --match-duration --out results.json`. Set `OBJELITH_BIN` to select the Objelith release used for a comparison.

## 4 KiB GET across worker counts

After adding signed-request reuse, the isolated 64-worker run reached 37,484 ops/s (34,345–40,780) versus Warp's 6,200 (5,717–6,490). That is 6.05× throughput, 14.8% of Warp's CPU per successful request and 11.7% of its peak RSS. Median p99 was 3.88 ms versus 34.97 ms. The same 4 KiB key was read for five seconds in each phase, with the client on CPU 0 and Objelith on CPUs 1–3. All five measured pairs completed without errors. [Samples and invocation flags](../benchmarks/objelith-warp-get-isolated-c64.json)

Both tools read the same 4 KiB object for five seconds per phase, pinned to one logical CPU. Each worker setting used one warm-up per tool and five alternating measured pairs. The clients checked response length in the measured workload. All measured requests succeeded. The server shared the host with the clients.

| Workers | s3anvil ops/s | Warp ops/s | Throughput ratio | CPU per operation | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 | 14,185 (11,179–14,459) | 5,821 (5,573–6,354) | 2.44× | 24.6% | 9.4% |
| 16 | 18,735 (14,688–25,990) | 5,894 (4,931–6,228) | 3.18× | 19.9% | 10.3% |
| 32 | 28,586 (22,784–32,065) | 6,160 (5,989–6,410) | 4.64× | 17.6% | 10.9% |
| 64 | 32,276 (23,297–35,473) | 6,201 (5,975–6,321) | 5.20× | 16.2% | 13.1% |
| 128 | 28,424 (26,367–29,651) | 6,360 (6,136–6,509) | 4.47× | 18.7% | 18.1% |

Percentages compare the s3anvil median with Warp's median. At 64 workers median p99 was 6.03 ms for s3anvil and 33.47 ms for Warp. The 128-worker run used the build with restore completion polling available. Every run used the same GET workload parameters apart from the worker count. [Four-worker samples](../benchmarks/objelith-warp-get-c4.json) · [Sixteen-worker samples](../benchmarks/objelith-warp-get-c16.json) · [Thirty-two-worker samples](../benchmarks/objelith-warp-get-c32.json) · [Sixty-four-worker samples](../benchmarks/objelith-warp-get-c64.json) · [128-worker samples](../benchmarks/objelith-warp-get-c128.json)

Separate eight-second `perf stat` runs measured about 92% utilization of the pinned client CPU at 64 workers and 96% at 128. Kernel and userspace cycles were roughly even. At these counts the client spent most of the available CPU time, and the 128-worker median throughput was below the 64-worker median. [CPU counter samples](../benchmarks/objelith-get-cpu-profile.json)

## Four-workload comparison after the signing change

Five alternating pairs per workload compared release builds of s3anvil and Warp v1.8.2 on one pinned client CPU and four workers. GET and mixed used five-second runs on both clients. PUT and multipart used fixed object counts in s3anvil and time limits in Warp. All 40 samples completed with zero recorded errors. [Samples and invocation flags](../benchmarks/objelith-warp-matched.json)

| Workload | s3anvil operations/s | Warp operations/s | Throughput ratio | CPU per operation | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 KiB GET | 14,191 (13,904–15,170) | 5,663 (5,382–6,026) | 2.51× | 24.9% | 9.5% |
| 4 KiB PUT | 1,469 (1,204–1,722) | 1,206 (1,125–1,230) | 1.22× | 21.1% | 16.1% |
| 1 MiB mixed | 1,231 (1,085–1,311) | 800 (747–861) | 1.54× | 39.0% | 22.3% |
| 64 MiB multipart PUT | 5.60 (5.04–6.18) | 6.00 (5.58–6.77) | 0.93× | 72.8% | 59.7% |

CPU and RSS columns show the ratio of s3anvil's median to Warp's. The GET median p99 was 1.35 ms for s3anvil and 2.87 ms for Warp. The entire multipart latency distribution for s3anvil covers completed uploads. Warp's distribution covers parts. The shared loopback transfer probe reached 1.52 GB/s. Server capacity was not isolated from client or host activity. The s3anvil release binary used for this run was unstripped.

## Initial comparison

On one pinned client CPU with four workers, s3anvil completed 2.54× as many 4 KiB GETs per second as Warp v1.8.2 and used 8.2% of its peak client RSS. The other workloads remain short of the 10× throughput target. GET was the only workload to reach one tenth of Warp's peak RSS. CPU per operation remained above one tenth on every workload.

Each row covers five measured pairs with alternating order after one warm-up per tool. Parentheses give the measured throughput range. The CPU and RSS percentages divide s3anvil's median by Warp's median. All 40 samples reported zero errors. [Samples, flags and build details](../benchmarks/objelith-warp.json)

| Workload | s3anvil operations/s | Warp operations/s | Throughput ratio | CPU per operation | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 4 KiB GET | 16,470 (13,850–16,780) | 6,473 (6,008–6,518) | 2.54× | 24.4% | 8.2% |
| 4 KiB PUT | 1,749 (1,574–1,834) | 1,414 (1,331–1,764) | 1.24× | 20.8% | 14.5% |
| 1 MiB mixed | 800 (767–830) | 842 (830–851) | 0.95× | 45.1% | 20.2% |
| 64 MiB multipart PUT | 5.74 (5.47–6.02) | 5.77 (5.17–6.56) | 0.99× | 74.9% | 70.2% |

The GET median p99 was 0.90 ms for s3anvil and 2.43 ms for Warp. The PUT median p99 was 6.40 ms and 8.65 ms respectively. The mixed percentiles cover all s3anvil operations and Warp GETs only. The multipart percentiles cover full s3anvil uploads and individual Warp parts. Warp's aggregate files supplied p99 but omitted p95. The fixture counted completed multipart objects using the server's listing.

Objelith shared a four-CPU host with the clients. The loopback transfer probe reached 1.73 GB/s. The run did not independently establish a server ceiling. Warp used five-second runs and s3anvil used fixed operation counts, so process startup can weigh differently on each tool.

The stripped builds measured 17.7 MB for s3anvil and 77.3 MB for Warp. Median wall time for five invocations of `--version` was 2.7 ms and 144 ms respectively. Startup was measured on the same host after the throughput runs.

## Matched-duration GET

A follow-up used a five-second window for both clients on the same 4 KiB object. Across five pairs, median throughput was 13,294 ops/s for s3anvil (13,049–15,172) and 5,587 ops/s for Warp (5,072–6,000). That is 2.38× Warp's throughput, 25.3% of its CPU per successful operation, and 9.2% of its peak RSS. Median p99 was 1.67 ms and 2.79 ms respectively. All ten samples completed without recorded errors. The two benchmark rounds used different builds and host load, so these measurements do not isolate the effect of using a duration. [Matched-duration GET samples](../benchmarks/objelith-get-duration.json)

## Multipart upload buffer reuse

A separate baseline profile on 16 uploads of 64 MiB with four workers attributed 59.6% of 722 userspace CPU samples to SHA-256 compression, 15.7% to the multipart async body, and 8.5% to CRC. Buffer reuse retains storage between parts while preserving seeded payloads, SigV4 signing, and SDK checksums. With SHA-256 cost fixed, eliminating every other sampled userspace cost would improve client CPU efficiency by at most about 1.68× on this profile. That bound applies to sampled CPU work. End-to-end throughput also depends on the server and transport.

Across five alternating pairs on one pinned client CPU, median peak RSS fell from 56,080 KiB (55,888–56,276) to 47,580 KiB (47,436–47,716), a 15.2% reduction. Median throughput rose from 5.03 to 5.79 objects/s, with overlapping ranges of 4.72–6.39 and 5.31–6.54 objects/s. The run did not establish a throughput gain. Both builds completed all uploads, and the baseline reader verified both builds' warm-up payloads. [Multipart buffer results](../benchmarks/objelith-multipart-buffers.json)

Reproduce the paired run with the two release binaries and `TMPDIR="$PWD/target" OBJELITH_REMOVE_GRACE_SECS=0 python3 benchmarks/multipart-buffers.py BASELINE CANDIDATE --out results.json`. To profile the baseline separately, run the same 16-object upload under `perf record -e cycles:u -F 499 -- taskset -c CPU`.

## Part concurrency

Five pairs on the same release build compared one and two in-flight parts per object. Both settings completed all sixteen 64 MiB objects in each sample. Median throughput was 6.21 objects/s (6.12–6.51) with one part and 6.24 objects/s (5.96–6.74) with two. Median peak RSS rose from 47,564 to 80,852 KiB. Throughput remained within the observed variation, so the default stays at one part. [Part concurrency samples](../benchmarks/objelith-multipart-parallel.json)

## Multipart signing backend

Five pairs on four workers uploaded sixteen 64 MiB objects per sample. The candidate enabled AWS-LC for the existing `aws-sigv4` dependency with the same signing and checksum behavior. Median throughput was 4.93 objects/s (4.75–5.23) for the default and 5.22 (4.80–5.78) with AWS-LC. Median client CPU per sample was 1.52 s and 1.53 s respectively. Both builds completed every upload and the baseline reader verified both builds' warm-up payloads. The client ran on CPU 0 and Objelith on CPUs 1–3. The throughput ranges overlapped and CPU use stayed level, so the default signer backend stays in place. [Samples and release build hashes](../benchmarks/objelith-multipart-aws-lc.json)

## Multipart request checksum experiment

Five alternating pairs used the same release binary, signed HTTP, four workers, and sixteen 64 MiB objects per sample. The default SDK policy sent a CRC32 checksum. `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` skipped the optional checksum. Median client CPU per sample fell from 1.45 s (1.44–1.48) to 1.36 s (1.30–1.38). Median throughput rose from 6.25 to 6.37 objects/s with overlapping ranges of 5.78–6.44 and 6.33–6.61. Both settings completed every upload, and the reader verified both warm-up payloads. The default policy stays in place. [Paired samples](../benchmarks/objelith-multipart-request-checksum.json) · [SDK checksum settings](https://docs.aws.amazon.com/sdkref/latest/guide/feature-dataintegrity.html)

## Streamed multipart uploads

Five alternating pairs uploaded sixteen 64 MiB objects per run with four workers and the same HTTP checksum policy. Streaming cut median peak client RSS from 51,616 KiB (51,236–51,640) to 19,760 KiB (19,616–19,984). Median throughput rose from 6.13 to 6.63 objects/s, with overlapping ranges of 5.55–6.73 and 6.57–7.15. Client CPU per sample rose from 1.53 to 1.84 seconds. Every run completed all writes and the baseline reader verified both warm-up datasets. [Release samples](../benchmarks/objelith-multipart-streamed.json)

The 64 KiB chunks carry payload signatures and the configured checksum. A 256 KiB chunk experiment produced overlapping CPU and throughput samples. Objelith round trips verified varied part sizes, parallel parts, checksums with SSE-S3, and buffered uploads under `when_required`. [Chunk size samples](../benchmarks/objelith-multipart-stream-chunks.json)

A separate matched five-pair run measured 5.87 completed 64 MiB objects/s (5.66–6.27) against Warp's 6.19 (5.59–6.36). The streamed build used 19,832 KiB of median peak client RSS, 24.9% of Warp's 79,680 KiB. Median CPU per object was 122.6 ms and 125.9 ms respectively. s3anvil records p99 for whole uploads, and Warp records it for individual parts. All ten samples completed without recorded errors. [Warp comparison samples](../benchmarks/objelith-warp-streamed-multipart.json)

## Multipart signing CPU

In both HTTP clients, SHA-256 compression accounted for over half of sampled userspace cycles. Five single-core OpenSSL probes hashed 8 MiB inputs at a median of 1.63 GB/s. At that rate, hashing the payload of one 64 MiB object takes 41.2 ms. The 1/10 CPU target for the observed Warp sample allows 12.6 ms for the entire upload. The probe measures the OpenSSL implementation on the benchmark host. [Profile and digest samples](../benchmarks/objelith-multipart-digest-rate.json)

An HTTP candidate generated each part twice so it could sign a precomputed SHA-256 digest and send CRC32 as a header. In five alternating pairs, median client CPU per sixteen objects fell from 1.81 to 1.62 seconds, while throughput changed from 6.88 to 6.34 objects/s with overlapping samples. Yielding after each MiB of preparation reduced CPU from 1.80 to 1.64 seconds in a separate five-pair run, with throughput medians of 7.40 and 6.66 objects/s. All runs wrote the expected byte counts and verified the warm-up objects. HTTP uses signed chunks. [HTTP experiments](../benchmarks/objelith-multipart-http-prehash.json)

## Signed streaming over HTTPS

The HTTPS upload signs a precomputed SHA-256 digest, includes any requested checksum header, and regenerates the same part in 64 KiB buffers. Across five alternating pairs with a locally trusted CA, the median peak RSS fell from 53,004 to 21,136 KiB. Median client CPU per sixteen 64 MiB objects rose from 2.10 to 2.36 seconds. Throughput medians were 5.78 and 5.28 objects/s, with overlapping ranges of 3.69–6.05 and 3.51–6.01. Both builds completed all writes and passed byte-for-byte verification of their warm-up datasets. [HTTPS release samples](../benchmarks/objelith-multipart-tls-prehash.json)

The release fixture inspects each transmitted part and independently calculates the SHA-256 and CRC32 header values. It includes a one-byte final part. Objelith verifies full readback with SSE-C and all supported checksums, including an upload under `when_required` with only the payload signature.

## Single-endpoint GET after routing changes

Five alternating release-build pairs used one Objelith endpoint, four workers, and a three-second window over the same 4 KiB object. The earlier build reached a median of 13,752 ops/s (13,608–14,524). The build with endpoint routing reached 13,641 ops/s (13,001–14,709). Median client CPU per operation was 44.1 µs and 43.8 µs respectively. All samples completed with zero errors. The measured difference was within run-to-run variation. [Single-endpoint routing samples](../benchmarks/objelith-endpoint-routing.json)

## Default GET after adding auto-termination

Five alternating release-build pairs used one 4 KiB object, one pinned client CPU, four workers, and a three-second measurement window with auto-termination disabled. The baseline reached a median of 14,146 ops/s (11,950–15,025), compared with 14,584 ops/s (10,798–15,397) for the new build. Median CPU per operation was 42.2 µs and 41.9 µs respectively. All reported requests succeeded. The measured difference was within run-to-run variation on the shared host. [Auto-termination default-path samples](../benchmarks/objelith-autoterm-default.json)

## Default GET after adding versioned mixed workloads

Five alternating release-build pairs used one 4 KiB object, one pinned client CPU, four workers, and a three-second measurement window. The baseline reached a median of 14,276 ops/s (13,734–14,457). The build with versioned workflows reached 14,354 ops/s (13,733–14,792). Median client CPU per operation was 43.4 µs and 42.6 µs respectively. All reported requests succeeded. The measured difference was within run-to-run variation. [Versioned-workload default-path samples](../benchmarks/objelith-versioned-default.json)

## Raw trace merge

Two concurrent Warp v1.8.2 captures against Objelith supplied 53,474 GET records. Repeating each input eight times gave both tools 427,792 records per run. Each compressed output preserved all request, error, object, and byte totals. Warp also analyzed the sorted two-capture output successfully.

Five alternating pairs on one pinned client CPU produced a median wall time of 1.72 s (1.63–1.84) for s3anvil and 3.14 s (3.08–3.25) for Warp. Median peak RSS was 23,268 KiB (23,100–23,312) and 493,388 KiB (489,580–503,256) respectively. s3anvil used 4.7% of Warp's peak RSS and finished 1.83× faster in this offline workload. s3anvil uses scratch disk while sorting. The commands use their default Zstandard levels, and Warp also runs its overlap checks. [Raw merge samples](../benchmarks/warp-raw-merge.json)

Run `python3 benchmarks/warp-merge.py FIRST.csv.zst SECOND.csv.zst --warp /path/to/warp --out results.json` to repeat the comparison with two raw captures.

## SigV4 request formatting

A release GET profile on one client CPU sampled 2,205 userspace cycles events. Hex encoding and timestamp formatting each appeared among the most frequent individual functions. The revised signer reuses its formatted UTC timestamp within each second and preallocates each hex output string. It signs the same payload and headers as the baseline.

In five alternating three-second pairs with four workers reading one 4 KiB key, median client CPU per successful operation fell from 44.23 µs (42.74–47.67 µs) to 41.95 µs (40.26–42.06 µs). Throughput medians were 13,635 and 14,191 ops/s, with overlapping ranges of 13,283–14,178 and 13,665–14,565 ops/s. Median peak RSS was 15,160 and 15,404 KiB. Every sample completed with zero failed operations and the expected byte count. [Samples and release build hashes](../benchmarks/objelith-signing.json)

## GET after adding provider extensions and reporting

Five alternating pairs compared the release builds before and after the ZIP, Snowball, fan-out, profiling and report server changes. The test read one 4 KiB key for three seconds per sample on one client CPU with four workers. Median throughput was 15,050 ops/s (14,482–15,646) before the changes and 14,541 ops/s (14,060–15,677) after. CPU per operation was 41.41 and 42.62 µs respectively. Both metrics overlapped across samples. All requests completed successfully and returned the expected byte count. [Samples and release build hashes](../benchmarks/objelith-extensions-get.json)

Run `python3 benchmarks/paired-get.py BASELINE CANDIDATE --out results.json` with the two release binaries to repeat the comparison.

## GET after adding snapshot appends and live reporting

Five alternating pairs on the same 4 KiB key measured 14,576 ops/s (14,302–15,192) before snapshot appends and live telemetry and 14,343 ops/s (13,909–15,238) after. Samples overlapped for throughput and CPU per operation. Median peak RSS increased from 15,720 KiB to 17,356 KiB, with ranges of 15,524–15,944 and 17,188–17,568 KiB. Telemetry was disabled and the commands performed only S3 GETs. [Samples and release build hashes](../benchmarks/objelith-snapshot-get.json)

A separate experiment cached the HMAC signing state and substituted the known digest for an empty payload. The measured median CPU per GET was 39.59 µs for the baseline and 39.96 µs for the candidate, with overlapping ranges. The experiment was reverted. [Five paired samples](../benchmarks/objelith-signer-cache-get.json)

## Lazy S3 SDK initialization

The benchmark now creates the AWS S3 client when a phase needs an SDK operation. Native GET still uses the AWS credential provider and the built-in HTTP client. In five alternating 4 KiB GET pairs, median peak RSS fell 11.3%, from 16,892 KiB (16,808–17,244) to 14,988 KiB (14,816–15,164). The baseline and candidate reached 16,511 ops/s (15,113–17,631) and 15,779 ops/s (14,724–16,463) respectively. Throughput and CPU ranges overlapped. All requests completed successfully and returned the expected byte count. [Samples and release build hashes](../benchmarks/objelith-lazy-sdk-get.json)

## SigV4 request formatting at 64 workers

The 4 KiB GET profile sampled 2,372 userspace cycles events. SHA-256 compression, request construction, and hex encoding each accounted for roughly 2.5%–4% of samples. A candidate built the encoded path and canonical request directly into reserved strings. Five alternating pairs put the client on CPU 0 and Objelith on CPUs 1–3. The baseline reached 33,366 ops/s (30,298–33,499) and the candidate reached 33,827 ops/s (20,178–34,870). Median CPU time per successful request was 29.74 µs and 29.63 µs respectively. The ranges overlapped, so the existing formatter stayed in place. [Samples and release build hashes](../benchmarks/objelith-request-format-get.json)

## Repeated signed GETs to one key

The client reuses a signed request for identical GET or HEAD requests in a single-object phase. Changing the signing time, credentials, operation, or key invalidates the cached request. In five alternating pairs on one 4 KiB object at 64 workers, reusing the request reduced median CPU per successful operation by 10.5%, from 27.75 µs to 24.82 µs. Individual paired reductions ranged from 2.2% to 17.5%. Median throughput rose from 36,006 to 39,693 ops/s. The client ran on CPU 0 and Objelith on CPUs 1–3. All measured requests succeeded. [Samples and release build hashes](../benchmarks/objelith-read-cache-get.json)

## Expected payload reuse for verified GETs

A five-second profile of fully verified 4 KiB GETs sampled 4,012 user-space addresses, with 258 in seeded payload generation. A candidate generated the expected bytes once per single-object phase and shared them among 64 workers. Five paired runs measured median CPU per request of 27.82 µs before and 26.59 µs with reuse. Individual pairs ranged from 4.7% higher CPU per request to 9.1% lower. Both builds reported zero failures. The ranges overlapped and two of five pairs regressed, so the existing verification path stays in place. Use `benchmarks/paired-get.py --verify` to measure byte verification. [Samples and release build hashes](../benchmarks/objelith-verified-read-payload-get.json)

## Streamed verification of 64 MiB GETs

Five alternating two-second pairs with four workers compared full byte verification before and after streaming. The client ran on CPU 0 and Objelith on CPUs 1–3. Median peak RSS fell from 279,480 KiB (279,328–279,768) to 18,100 KiB (17,736–18,860). Median throughput rose from 13.20 objects/s (12.10–14.06) to 36.47 (34.94–38.52), and median CPU per object fell from 75.00 ms to 27.47 ms. Median p99 fell from 413.70 ms to 144.00 ms, with a 653.31 ms p99 in the slowest streaming sample. Every measured operation passed full byte verification. Both binaries were s3anvil releases. [Samples and release build hashes](../benchmarks/objelith-streamed-verification-get.json)

## Verified ranges near the end of large objects

A profile of a 4 KiB range near the end of a 256 MiB object attributed 3,107 of 3,134 user-space samples to preparing the expected payload. The verifier now seeks directly to the corresponding word in the seeded stream. A compatibility test checks byte-for-byte equivalence at aligned and unaligned offsets, and the benchmark reads an object written by the previous release.

Five alternating three-second pairs with four workers increased median verified throughput from 26.95 reads/s (25.74–27.70) to 4,835 reads/s (4,545–4,892). Median CPU per request fell from 36.90 ms to 84.08 µs and median p99 from 257.92 ms to 2.90 ms. All measured requests succeeded. Both clients used CPU 0 and Objelith used CPUs 1–3. [Samples and release build hashes](../benchmarks/objelith-seek-verified-range.json)

## Batched cleanup of versioned runs

Five alternating pairs removed 1,102 object versions and one delete marker from a disposable Objelith run in each sample. Median cleanup time fell from 1.328 s (1.069–1.435) to 0.055 s (0.049–0.075), a 24.2× improvement over the previous release. Median client CPU time fell from 0.27 s to 0.01 s. Peak RSS increased from 17,972 to 19,172 KiB. All samples left the run prefix empty and preserved an unrelated object. Setup ran outside the measured interval. [Samples and release build hashes](../benchmarks/objelith-batched-clean.json)
