---
title: Generate more load
description: Use several processes or machines when one CPU core isn't enough.
---

One s3anvil process uses one CPU core, plus the others to hash large PUT bodies and multipart
parts. Offloading starts at 64 KiB, or at 256 KiB on CPUs with SHA instructions. When a core is
full, add agents.

## More cores on one machine

```sh
s3anvil distributed get $RUN --agent local --agent local --agent local --agent local \
  --concurrency 64 --duration 60
```

## More machines

```sh
s3anvil distributed get $RUN --agent bench@host1 --agent bench@host2 \
  --concurrency 128 --rate 20000 --duration 60
```

Agents run over SSH, with no daemon to install. Each host needs:

- the same `s3anvil` version on its `PATH`
- a known SSH host key and key login
- S3 credentials and a route to the endpoint

Agents split the keys, the workers and the rate between them, so `--concurrency` and `--rate` are
totals. They start together and the result merges their latency histograms. It also reports any
operations lost with a failed agent.

`--max-start-skew-ms 500` fails the phase when agents start too far apart. Keep the clocks in sync.
`--start-at` takes an RFC 3339 time if you need to line up with something else.

## Several endpoints

List the nodes of a cluster when you create the run:

```sh
s3anvil bench put --bucket bench --endpoint 'http://node{1...4}:9000' --objects 10000
```

`--endpoint file:hosts.txt` reads one URL per line. `--resolve-endpoints` turns each DNS address into
its own endpoint. Requests go round-robin. `--endpoint-select least-in-flight` prefers the least busy
node.

## One object, several uploaders

```sh
s3anvil shared-upload $RUN --agent local --agent local --size 104857600 --part-size 5242880
```

The agents upload parts of a single object under one upload ID. s3anvil then verifies the result. The
object stays in a new run, named in the first line of output. Run `clean` on that one too.

## Is it the network?

`netbench` measures plain TCP between two hosts, without S3:

```sh
s3anvil netbench receive 192.0.2.10:9001 --connections 4 --bytes 67108864
s3anvil netbench send 192.0.2.10:9001 --connections 4 --bytes 67108864
```

It has no encryption or login. Use it on a trusted network only.
