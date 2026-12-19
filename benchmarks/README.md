# Benchmarks

`objelith-warp.py` runs s3anvil and [Warp](https://github.com/minio/warp) in alternating pairs against
a fresh objelith server and saves every sample. It needs Linux, curl, zstdcat, taskset and free disk
space for one dataset.

```sh
export TMPDIR="$PWD/target" OBJELITH_BIN=/path/to/objelith
python3 benchmarks/objelith-warp.py --warp /path/to/warp --isolate-server \
  --concurrency 16 --pairs 5 --duration 10 --warmup 3 --out target/closed-loop.json
python3 benchmarks/objelith-warp.py --warp /path/to/warp --isolate-server \
  --concurrency 64 --pairs 5 --duration 10 --warmup 3 --only get-64KiB --rate 1000 --out target/paced.json
python3 benchmarks/warp_compare.py target/closed-loop.json
```

`--isolate-server` pins the client to one CPU and the server to the others. Run nothing else on the
machine. The script refuses to print ratios when the two tools did different work.

`results/` holds the published numbers. After replacing them, run `python3 benchmarks/charts.py` to
update the README chart and the website.

[HISTORY.md](HISTORY.md) has the engineering notes and experiments from development. The other JSON
files are its raw data.
