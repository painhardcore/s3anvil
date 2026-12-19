# s3anvil

s3anvil benchmarks S3 endpoints, checks the bytes they return and compares saved runs offline.

Build it with `cargo build --release --locked`. Version 1.0.0 is tested on Linux x86_64 only, and some features have never run against a live provider. The [known gaps](docs/coverage.md#release-verification-for-100) list them. Credentials come from the AWS SDK default chain. Set `AWS_CA_BUNDLE` to trust a custom PEM bundle.

Diagnostics, reports and exports redact recognized credentials, signed URLs, configured secret environment values and `S3ANVIL_SIGNED_OPTIONS` values. s3anvil rejects endpoints, COSBench driver addresses and agent names that contain them. It records object keys, bucket names and other identifiers as given, so check manifests, traces and reports for confidential names before sharing them.

GET, PUT, HEAD and ranged GET go through a built-in HTTP/1.1 client that signs with SigV4 and keeps one connection per worker. Multipart transfers and standard control operations use the AWS SDK. On one core the built-in client needs about a fifth of the SDK's CPU per request.

## Run against Objelith

Start with an existing bucket. Replace the endpoint below with your Objelith address and set AWS credentials for that server.

```sh
target/release/s3anvil bench put --endpoint http://127.0.0.1:9000 --bucket bench \
  --objects 256 --size 4096 --concurrency 4
```

The first stdout line gives the run directory. Substitute that path for RUN below. Each phase prints a JSON summary and writes a result file beside the manifest. If it cannot write the file, for example on a full disk, the command still prints the summary and then fails.

```sh
target/release/s3anvil test RUN
target/release/s3anvil bench get RUN --concurrency 4 --requests 16000
target/release/s3anvil bench mixed RUN --rate 500 --requests 5000
target/release/s3anvil distributed get RUN --agent local --agent local --trace
target/release/s3anvil analyze RESULT.json
target/release/s3anvil compare BASELINE.json CANDIDATE.json
target/release/s3anvil clean RUN
```

Use `compare --min-throughput-ratio 0.95 --max-p99-ratio 1.10` to turn a comparison into a CI check. The command prints both runs' rates and latencies and exits nonzero when a limit is crossed. Add `--max-ttfb-p99-ratio` when both runs measured first-byte latency. New results check that the payload and protocol settings match. Older results still compare, with the settings check marked unavailable.

A run owns one UUID prefix. Cleanup aborts incomplete uploads and deletes versions and delete markers under that prefix in batches of up to 1,000. It requires bucket listing and delete permissions. The manifest remains available after interruptions and cleanup. Use one controller per run directory.

Repeat `--additional-bucket NAME` to spread a dataset across existing buckets in the same region and endpoint group. Key indices cycle through the primary and additional buckets. Reads use the same assignment, `suite` checks each bucket, and `clean` visits every bucket. Use `additional_buckets` in JSON scenarios.

Pass `--fresh-keys --duration 5` to `bench put` or `bench multipart-put` to measure five seconds of first writes. This creates a write-only run. Each request gets a unique key across workers, and `clean RUN` removes its uploads and objects.

Use `bench put --post` to upload the seeded objects through signed S3 POST forms. The policy limits each upload to its exact key and size. Use `test RUN` to verify the objects with GET.

Set `--cors-origin https://app.example` when preparing or discovering a run, then use `bench options RUN` to measure unsigned CORS preflights. Use `--cors-method put` when saving the origin to check a different method.

Use `bench range RUN --byte-range 0-399` for a fixed slice or `--byte-range 0-399/100` for reproducible random 100-byte slices inside that window. Use `--random-range` alone for a seeded length and offset on each request. Objects of one or two bytes are read in full. Bounds are inclusive and must fit the smallest object in the run. The same setting works with `distributed range` and with a nonzero range weight in mixed workloads.

Use `--random-size --size 1048576` for repeatable positive sizes up to 1 MiB. The sampler uses a logarithmic distribution with a linear lower tail and switches to uniform sampling for maxima up to 256 bytes. This setting requires manifest version 6. Use `--size-weights 4096:80,8192:20` to choose exactly 4096 or 8192 bytes. Use `--size-weights ranges:4096:80,8192:20` to choose uniformly within 0–4095 or 4096–8191 bytes with the same weights. A zero weight skips a range while preserving its boundary. Use `--zero-payload` to measure how compressible objects affect the backend. Verified reads use the saved size distribution and payload pattern.

`s3anvil discover --bucket BUCKET --prefix PREFIX --limit N` records existing keys and sizes. Use `bench get RUN --size-only`, `bench range RUN --size-only`, or `bench stat RUN` against that manifest. Discovered runs support read-only operations and preserve the original keys. Pass `--anonymous` to discover and read objects through public bucket access.

Use `--checksum sha256` on PUT or multipart PUT to request a server-validated checksum. Use `crc32`, `crc32c`, `crc64nvme`, `sha1`, `sha256`, `sha512`, `md5cs`, `xxh64`, `xxh3` or `xxh128` for stored checksums. For full-object multipart CRC, use `crc32-fo`, `crc32c-fo` or `crc64nvme`. Use `md5` for Content-MD5 on PUT and each uploaded part. This mode requires no stored MD5 and makes no assumption about ETags. Full reads request any configured stored checksum and verify the seeded payload. Use `--sse-s3` to request server-managed AES256 encryption and verify the encryption metadata on upload and readback. [S3 checksums](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html) · [SSE-S3 request headers](https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-s3-encryption.html)

Use `--sse-c` with an HTTPS endpoint to supply an AES256 customer key. Set `S3ANVIL_SSE_CUSTOMER_KEY` to the base64 encoding of a 32-byte key on every process that reads or writes the objects. The manifest records the encryption mode and keeps the key in the process environment. [SSE-C request headers](https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-s3-c-encryption.html)

Use `--sse-kms-key-id KEY` with `bench put` or `bench multipart-put` to request SSE-KMS. PUT, multipart, and COPY send the configured key identifier. Reads verify the encryption metadata, and the backend resolves any KMS alias. The manifest stores the identifier in version 2 so older clients reject the run before issuing writes. [SSE-KMS request headers](https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-kms-encryption.html)

`bench --help` lists operations. GET verifies seeded bytes unless you pass `--size-only`. `bench mixed` issues nine GETs per PUT by default. `--mix get=6,put=2,stat=1,list=1` sets other weights over get, put, stat, list and range. The split is exact over each block of operations as long as the sum of the weights. Use `--duration SECONDS` for a time limit or `--requests N` for a fixed operation count. The time limit stops new work and lets in-flight operations finish. For duration-based runs without a rate, the scheduled count records work admitted before the deadline. A fixed rate gives each worker scheduled arrivals. If its previous request is still in flight at an arrival deadline, the worker counts a miss. Latency for completed paced operations includes time since their scheduled arrival. S3 calls use one attempt. Reported rates count successful logical operations.

Use `bench mixed RUN --sequence get,stat,get,put --requests 100` to cycle through an explicit list of up to 32 operations. In a JSON phase use `"sequence": ["get","stat","get","put"]` under `load`. Choose either a sequence or weights. A fixed dataset follows global request numbers. Live pools use the sequence within each shard. Concurrent requests can finish out of order. Use one worker for serial execution.

To measure a changing set of keys, start with a writable run and give the mixed phase a global live object budget. For a run with 32 seeded objects, the following workload issues 100 GETs, 20 HEADs, 40 new PUTs and 40 DELETEs.

```sh
s3anvil bench mixed RUN --requests 200 --concurrency 4 --live-keys 128 \
  --mix get=5,stat=1,put=2,delete=2 --trace
```

The phase seeds an independent copy of the dataset under a fresh prefix before the clock starts. Readers sample published keys and keep them available until their reads finish. A delete reserves its key and a successful PUT adds a new one. After a failed PUT, a separate GET checks the full payload even with `--size-only`. After a failed DELETE, a HEAD returning 404 releases the slot. These checks use the request timeout or 30 seconds by default. The original request still counts as failed. Unconfirmed mutations retain their slot and stay out of circulation. The final listing checks every remaining key and size outside the measurement window. Use `clean RUN` to remove these objects, including interrupted phases. The original seed objects remain usable until cleanup.

The limit includes initial objects and pending writes. Allow headroom for concurrent requests and net growth. If the pool runs out of space or has no eligible key, the phase cancels the unsent operation, reports the error and stops the affected shard. Agents split the budget and run the weights independently. Use `live_keys` inside a scenario phase's `load` object. Scopes and `--key-order` apply to fixed datasets. Live traces include `pool_phase` so a key index can be matched to its prefix.

A latency percentile with no successful samples appears as `null`. InfluxDB omits unavailable percentiles. Mixed summaries expose successful counts and p50, p95 and p99 latency in microseconds under `by_op`. Saved reports keep the underlying histograms. When any contributing run lacks that breakdown, the merged result retains only the aggregate latency distribution.

The first SIGINT or SIGTERM stops scheduling. In-flight and unstarted operations count as cancelled. The command saves and prints the partial result, then exits nonzero. A second signal exits at once. Every summary reports scheduled, started, completed, successful, failed, missed, cancelled and retried counts, plus any operations it cannot account for. Multipart, tagging and consistency checks issue several S3 calls per operation.

Use `--read-retries N` on GET, range, or stat to retry transient server and connection failures. The exponential backoff starts at 20 ms by default and can be set with `--retry-delay-ms`. Latency includes retry time, and `retried` counts additional attempts. A request timeout covers the whole logical read, and a timed phase stops starting retries when its window ends.

Use `bench delete RUN --delete-batch-size 1000` for one timed pass over run-owned objects. Each operation sends one DeleteObjects request to a single bucket. Batches follow bucket order and the last batch per bucket may be short. A missing, duplicate or unexpected key or a per-key error fails the batch. Requests count batches. A second delete on a versioned bucket can add delete markers. Use `clean RUN` to remove owned versions.

Add `--first-object` to `list` or `list-scan` to measure the arrival of the first decoded nonempty page. Reports, comparisons and trace columns keep this metric separate from time to first byte.

With `--rate` and `--trace`, `start_us` records the intended arrival, `dispatch_us` records the start of the logical request and `finish_us` records completion. All three are relative to phase start. Latency and first-byte times include scheduling delay. The summary counts missed arrivals separately.

Use `--ttfb` on GET or range to measure the first response body byte separately from full operation latency. The summary includes sample count and p95/p99 in microseconds. Saved histograms merge across runs and agents, and compressed traces include the per-request value. Empty responses have no first-byte sample.

Set `--request-timeout-ms` to limit how long a started logical operation waits for the endpoint. A timeout counts as a failed operation.

On a versioned bucket, `bench versioned-mixed RUN` records the version IDs returned by PUT and issues GET, HEAD, and DELETE against specific versions. Its default weights are 45 GET, 30 HEAD, 15 PUT, and 10 DELETE. Set weights with `--mix get=45,stat=30,put=15,delete=10`. The PUT weight must cover the DELETE weight. The workload seeds one version per key before timing. Use `--seed-versions N` to seed N versions per key. GET and HEAD then choose uniformly among all seeded versions, and GET verifies the payload of the chosen version. Each worker tracks a bounded pool of versions created during measurement and deletes only versions from that pool. `clean RUN` removes remaining versions under the run prefix.

Use `bench multipart-put` to prepare a multipart dataset with 8 MiB parts. Set `--part-size BYTES` to change the size or add `--min-part-size BYTES` for repeatable variable-length parts. Set `--part-concurrency` to allow multiple in-flight parts per object. The default is one. `bench multipart RUN --requests N` reads one part per operation, cycling through part numbers on repeated passes over the keys. It checks part contents by default. In upload results, `successful` counts whole objects. The separate `upload_parts` histogram counts successful parts of completed objects. A merge omits that histogram if any input lacks part measurements.

To upload one object across agents, use a fixed-size run with one writable bucket and endpoint as a template. The first output line names a fresh run next to the template.

```sh
s3anvil shared-upload RUN --agent local --agent local --size 10485797 --part-size 5242880
```

The agents upload odd and even parts under one upload ID. With more agents the coordinator assigns part numbers round-robin. Use `--part-concurrency` for up to eight outstanding parts per agent and `--timeout-s` to limit the agent stage (default 300 seconds). Each agent needs its own credentials. The coordinator checks part numbers, completes the object and verifies the entire payload. The new run's `shared-upload/summary.json` records part assignments, latency samples in completion order and verified bytes. On failure it tries to abort and clean the new run. Use `clean NEW_RUN` for recovery or to remove a successful upload.

To read a shared object, use the new run or any one-object multipart run. Run `distributed multipart RUN --agent local --agent local --requests 100 --random-parts --ttfb --trace`. Each logical request samples a part with replacement using the dataset seed and global request number. Traces record one-based part numbers.

Multipart objects may exceed 64 MiB. The maximum is 10,000 times the configured minimum part size, subject to the backend's limit. The MD5, MD5CS, SHA512 and XXH modes buffer each part to calculate its header. For other modes, an explicit HTTPS endpoint streams 64 KiB buffers under a precomputed SHA-256 payload signature and sends any configured checksum as a header. With those same streaming modes, an explicit HTTP endpoint streams signed 64 KiB chunks under the default SDK checksum policy and uses buffered, signed parts under `AWS_REQUEST_CHECKSUM_CALCULATION=when_required`. Full, ranged, and part reads use up to 64 KiB of expected-payload storage per worker. The verifier seeks directly to the requested byte offset and checks the seeded bytes. [S3 multipart limits](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html)

Use `bench list-scan RUN` to verify every seeded key and size through an ordered, paginated ListObjectsV2 scan. Each successful operation represents one complete scan. Use `--list-page-size` to set the maximum number of keys per response and `--requests` to repeat the scan. Run it before phases that add or delete keys in the dataset. On a versioned bucket, `--list-versions N` scans with ListObjectVersions instead and requires exactly N data versions of every key, with matching sizes and no delete markers. Repeat `bench put RUN` to create the versions first.

Save a server-side SQL query with `discover --select-query 'SELECT * FROM S3Object'`, then run `bench select RUN` or `distributed select RUN --agent HOST`. CSV is the default input and output. Use `--select-input csv-header`, `json-lines`, or `json-document` for other inputs, and `--select-output json` for JSON results. Pass `--select-sha256 HEX` if the exact record bytes should have the same digest for each object. Counts include completed queries and returned record bytes. The target must support S3 Select. [S3 Select availability](https://docs.aws.amazon.com/AmazonS3/latest/userguide/selecting-content-from-objects.html)

On Linux, pass `--interface lo` or another interface name to dataset creation or discovery. Both the native HTTP client and the SDK bind their S3 sockets. All agents need that interface and permission to bind it. The option does not change DNS, SSH or credential-provider routing. The manifest records the interface.

Add `--prefix-per-worker` when creating a dataset to split keys into subdirectories by index modulo the initial concurrency. The layout stays fixed when later worker counts change. The default uses a shared run prefix.

Use `discover --versions --bucket BUCKET --prefix PREFIX` to capture explicit version IDs and sizes, including older versions behind a delete marker. Discovery skips the delete markers themselves. The limit counts data versions across pages. Add `--flat` to skip nested paths in ordinary or versioned discovery. Use `bench get RUN --size-only`, `bench range RUN --size-only`, `bench stat RUN` or `bench list RUN`. The client checks version IDs in GET and HEAD responses and follows both pagination markers to find the requested version during LIST. Discovered runs stay read-only.

Use `--repeat 3` on a finite GET, HEAD, range or ZIP read pass to issue three logical requests per key. Use sequential or shuffled order without an explicit request count. Repetitions have adjacent logical indices and can overlap. Assignment is static by default. With `--dynamic`, the next free worker claims the next unpaced read from its own shard. Key ownership stays fixed across agents. For example, `distributed get RUN --agent local --agent local --concurrency 4 --repeat 3 --dynamic --key-order shuffled --trace` covers each key three times.

Use `--key-order` with `get`, `stat`, `range`, `list`, `zip-get` or `mixed`. The seed, shard count and operation index determine each choice. The default is sequential. Explicit key scopes sample uniformly. Live pools select from currently eligible keys.

| Order | Distribution within each shard |
|---|---|
| `shuffled` | Visit each key once per pass in seeded order. Also supported by `test`. |
| `random` | Uniform with replacement. |
| `zipfian` | Sample rank *k* with probability proportional to *k* raised to −0.99, starting at rank 1. |
| `latest` | Reverse Zipfian over key indices. Higher indices are considered newer, regardless of modification time. |
| `hotspot` | Send 80% of accesses to the first fifth of keys, rounded up, and the rest to the remaining keys. |
| `exponential` | Concentrate 95% of accesses in the first 1% of the index range before rounding. |

Run `s3anvil suite RUN --extended` to check ranges, conditional reads, copies and deletes, checksum and self-copy rejection, delimiter pagination, multipart validation and abort, tag removal, and version deletion under legal hold. The legal hold case requires an Object Lock bucket.

On an existing S3 Express directory bucket, prepare a run with `bench put --bucket BUCKET --region REGION`, then use `bench append RUN`. Each measured operation creates a small prefix, appends the dataset's configured payload size with CRC64NVME, and verifies the entire object. The reported byte count covers appended bytes. The SDK handles directory-bucket session credentials. [S3 directory bucket append](https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-buckets-objects-append.html)

Use `bench acl-get RUN` to read object ACLs and `bench acl-put RUN` to set a canned ACL on the dataset. The default grants the bucket owner full control. Set `--acl private` or `--acl bucket-owner-read` on a bucket that accepts those ACLs.

Use `--archive-class glacier` or `--archive-class deep-archive` during PUT or multipart PUT on an archival-capable endpoint. Run `bench restore RUN --restore-days 3 --restore-tier bulk` to measure acceptance of the asynchronous restore request. Add `--restore-wait SECONDS` to include completion time, detected by polling HEAD once a second.

On an Object Lock bucket, `bench retention RUN` sets the current versions to governance retention for 60 seconds. Add `--retention-versions 2` to list, protect and verify the two newest data versions per run key by version ID. It skips delete markers. The requested count must exist before that key is changed. Each key counts as one logical operation. Discovery remains read-only. Run ordinary cleanup after expiry or use `clean RUN --bypass-governance` with a principal that has permission to bypass governance retention.

Use `--autoterm` to stop a local or distributed run early when successful operations/s and bytes/s stay steady. In distributed runs the controller combines each agent's one-second readings and stops all agents together. Failures reset the window. The default window is 15 samples, each within 7.5% of its window mean. Use `--autoterm-window SECONDS` and `--autoterm-tolerance PERCENT` to tune the check. The maximum runtime defaults to 300 seconds and can be set with `--duration`. In-flight requests finish normally. Results mark a steady-state stop with `stable: true`.

Repeat `--peer-endpoint URL` when creating a dataset to add nodes that serve the same bucket as `--endpoint`. Runs use round-robin routing by default. Pass `--endpoint-select least-in-flight` to prefer the node with the fewest outstanding operations on each agent. Multi-endpoint summaries include success, failure and byte counts per endpoint. Use `peer_endpoints` under `dataset` in JSON scenarios. Cleanup uses the primary endpoint.

Use a quoted range such as `--endpoint 'https://node{01...08}.example.com'` or `--endpoint file:hosts.txt`. A file takes one URL or range per line. The manifest stores the expanded URLs, so agents can run without the original endpoint file.

Use `--resolve-endpoints` with a path-style endpoint to save each DNS address as a separate endpoint. HTTPS certificates must cover the resolved IPs.

Set `--observe-endpoint` when creating a run to direct `bench atomic` HEAD, GET, and LIST requests to a second endpoint. Both endpoints must serve the same bucket. The benchmark checks the two acknowledged generations and listing visibility after deletion.

Use `bench atomic RUN --atomic-overlap` for concurrent overwrites. Each probe writes a nonempty object at the configured size, then starts two new PUTs, a GET and a HEAD on the same key. During the race a read may observe any complete generation. Once both writes finish, HEAD, GET and LIST must agree on one of the new generations. The check compares generation metadata, opaque ETags, lengths and every byte, including the last partial 4 KiB block. Each concurrent probe retains up to three payloads. Add `--atomic-rounds 3` to repeat the race on the same key. Only the settled generation carries into the next round. After the final round, every configured endpoint must agree on the object and then list it as absent after deletion.

For a shared working set, run `s3anvil atomic-pool RUN --keys 16 --rounds 10 --concurrency 4 --seed 42`. The command creates a new run and seeds one generation per key. In each round, workers independently select a key, an endpoint and an operation with weights of 40 PUT, 45 GET and 15 HEAD. Add `--list-weight 10` to give an isolated LIST cycle a weight of 10 alongside those three operations. Each cycle creates a key, overwrites it and deletes it. After each acknowledgment, a different endpoint checks the listed key, size and opaque ETag or confirms absence. With one endpoint the same server handles all checks. The summary counts the six requests as one scheduled cycle. A racing read may observe the last settled generation or a complete write from that round. After each round the controller checks every changed key with HEAD, GET and LIST on every endpoint. It checks all keys at the end and verifies listing visibility after deletion. The summary in `atomic-pool/summary.json` counts the randomized operations separately from the verification requests. Use a standard writable dataset without encryption or checksum settings. Cleanup runs automatically.

## Correctness checks and fault injection

```sh
s3anvil capabilities RUN --require list-v2 --junit discovery.xml
s3anvil capabilities RUN --probe --junit compatibility.xml
s3anvil model RUN --seed 42 --steps 100 --keys 8
s3anvil differential BASE_RUN CANDIDATE_RUN --profile base --candidate-profile next --junit comparison.xml
s3anvil bench get RUN --fault throttle --fault-every 3 --fault-attempts 2 --read-retries 2
s3anvil gate RUN/Get-*.json --max-failed 0 --max-missed 0 --max-retried 4 --junit checks.xml
```

`capabilities` reads bucket settings and reports support, disabled features, denied access and unsupported APIs separately. Repeat `--require` for features that must be enabled. Only `--probe` runs the active compatibility suite and writes disposable objects.

`model` generates a repeatable history of PUT, GET, HEAD, range, COPY, DELETE and LIST operations. It checks each result against an in-memory model, including absent keys, then checks the inventory and reads every surviving object. `differential` repeats that history on two targets, validates each independently and reports the first HTTP status difference. Use two ordinary single-bucket runs as templates. Each target gets a fresh run prefix. The tool attempts cleanup and keeps `model/steps.json`, `responses.json` and `result.json` under the printed run directories. The two optional profiles select separate AWS credentials.

Faults are deterministic and local to the client. GET, range and stat support simulated connection resets, throttling and timeouts. Timeouts require `--request-timeout-ms`. Use `--fault corrupt` with verified nonempty reads to change a byte after receipt. The interval starts at request zero. Only reset and throttle can affect multiple initial attempts. Inspect `injected` in the summary and `injected_attempts` in traces.

`gate` reads saved phase reports. By default each needs a success, zero failures, zero missed arrivals and complete accounting. Interrupted or cancelled work fails. Set `--min-successful`, `--max-failed`, `--max-missed`, `--max-retried` and `--max-p99-us` for CI. JUnit output requires a new file.

## Request controls

Use `bench get RUN --range-concurrency 4` to fetch four disjoint parts of each object concurrently through the SDK. Choose 2–64 slices and at most one slice per byte of the smallest object. Each logical GET has one latency sample and one retry budget. The first-byte metric uses the earliest slice. `--sdk` also selects the SDK for ordinary GET, range, stat and PUT.

For closed-loop GET, range, PUT and multipart PUT, set `--bandwidth`, `--agent-bandwidth` or `--worker-bandwidth` in bytes per second. The first limit is divided across agents and then workers. Each worker uses the smallest applicable share and waits for the logical payload budget before dispatch. Unused shares stay idle. Retries and protocol overhead can add network traffic.

Native signed GET, range, stat and PUT support extra SigV4 fields. Use lowercase `x-` extension parameters and headers, `x-amz-meta-*` metadata, `content-type`, `content-disposition`, `cache-control` or the StorageGRID `consistency-control` header. Consistency values are `all`, `available`, `strong-global`, `strong-site`, `read-after-new-write` and `weak`. Other `x-amz-` fields are reserved. Configure identical values in the coordinator and each agent environment. Reports record a settings fingerprint. Keep secrets out of user-defined labels, object names and custom fields.

```sh
export S3ANVIL_SIGNED_OPTIONS='{"headers":{"x-amz-meta-class":"trial"},"query":{"x-tenant":"a b"}}'
s3anvil bench put --bucket BUCKET --endpoint URL --signed-options
```

For legacy endpoints use `--signature-v2` on native requests with explicit path-style endpoints and no URL path prefix. This uses [S3 Signature Version 2](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/RESTAuthentication.html). Extra signed options require SigV4. SDK setup and cleanup keep their usual authentication.

## Custom object names and existing trees

`bench put --bucket BUCKET --key-template 'logs/day-{index}.dat' --key-width 6` produces names such as `logs/day-000042.dat` under the run prefix. Custom indices are decimal, default to 16 digits and must fit the full key range. Templates take one placeholder and safe relative path components. Without either option, generated names keep the original hexadecimal format.

`discover --bucket BUCKET --prefix existing/ --tree paths.txt` imports a read-only inventory without issuing LIST. The prefix is prepended literally. The [elbencho text tree format](https://github.com/breuner/elbencho/blob/7b5c7dded837ed67e814ce7cfae885a9823a7625/tests/tests_posix/mixedsizes-customtree.t#L35-L44) uses directory and file records. File sizes are decimal bytes. For example, this inventory selects `existing/logs/day-000042.dat`.

```text
d logs
f 512 logs/day-000042.dat
```

Use `bench get RUN --size-only` for existing data. For objects written by s3tester, `test RUN --s3tester-legacy` or `bench get` and `bench range` with the same flag check every byte against the object key repeated in 4,096-byte blocks, as [s3tester `-verify 3`](https://github.com/s3tester/s3tester/blob/bc10c89106dc900ab263b097a20c3c5a62b16df3/operations.go#L445-L515) does. `discover --tree` rejects duplicate files, unsafe paths and inventories over `--limit`.

## Iceberg REST catalog

Set `ICEBERG_TOKEN` to a bearer token, or set both `ICEBERG_CLIENT_ID` and `ICEBERG_CLIENT_SECRET` to use the catalog's OAuth client credentials endpoint. For Objelith, set them to the S3 access key and secret key. Create the warehouse bucket before preparing a run. Configure credentials on each agent for a distributed phase.

```sh
s3anvil iceberg prepare --endpoint http://127.0.0.1:9000/_iceberg --warehouse s3://bench --tables 32
s3anvil iceberg catalog-read RUN --duration 10
s3anvil iceberg catalog-commits RUN --requests 100 --concurrency 1
s3anvil iceberg catalog-mixed RUN --trace
s3anvil clean RUN
```

Reads issue namespace and table list, load, and existence requests. The commit workload measures table property updates and verifies each response. The mixed workload schedules one property commit for every four reads. These phases report response body sizes. Cleanup requests a purge of the run's tables before dropping the namespace.

For a snapshot workload, pass `--data-endpoint URL` to `iceberg prepare`. This is the S3 endpoint for the warehouse, with credentials from the AWS provider chain. Use `--data-region` when the signing region differs from `us-east-1`.

```sh
s3anvil iceberg catalog-append RUN --duration 10 --rows-per-file 1024 --files-per-commit 2
```

Each operation generates and uploads Parquet files, writes an Avro manifest and manifest list, and commits a snapshot. The byte count includes the files staged for successful snapshots. A definitive catalog conflict triggers up to three retries using the original Parquet files. Use `--commit-retries` to change this limit. The result records how many retries started. Catalog purge removes files left by failed attempts on Objelith.

On a catalog that supports Iceberg REST views, pass `--views` to prepare a SQL view for each table. Run `iceberg catalog-views RUN` to list, load, and check views, or `iceberg catalog-view-commits RUN` to commit view properties. Cleanup drops the run's views before removing their tables.

On a catalog that supports server-side scan planning, run `iceberg catalog-plan RUN`. Each operation requests a plan, polls submitted plans, and follows continuations. Run `catalog-append` first to measure planning on tables with data files. The reported byte count covers the plan responses. [Iceberg REST API](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)

## MinIO-compatible archive workloads

```sh
s3anvil bench zip-prepare --endpoint http://127.0.0.1:9000 --bucket bench --objects 256
s3anvil bench zip-get RUN --key-order random --duration 10
s3anvil bench snowball --endpoint http://127.0.0.1:9000 --bucket bench --objects 32 --batch-size 16
s3anvil bench fanout --endpoint http://127.0.0.1:9000 --bucket bench --objects 32 --batch-size 16
s3anvil test RUN
s3anvil clean RUN
```

ZIP preparation uploads one archive per bucket. ZIP reads request a member through the server's extraction API. In the Snowball and fan-out examples, `--objects` counts batches and `--batch-size` counts members per batch. Snowball uploads one tar and checks that its first member is present. Fan-out sends one payload and checks the result for every destination key. Both report logical object bytes. Run `test RUN` to verify every member.

Use `s3anvil profile RUN --type cpu --duration 10 --output profile.zip` to capture a profile from the run's MinIO-compatible admin endpoint. The command needs admin credentials and can run alongside a benchmark.

## YCSB record workloads

Load one S3 object per record, choosing the record size in bytes. Use the resulting directory as `RUN`.

```sh
s3anvil bench put --bucket bench --objects 1000 --size 1000 --concurrency 4
s3anvil bench mixed RUN --ycsb a --requests 10000 --concurrency 4
s3anvil bench mixed RUN --ycsb d --requests 10000 --concurrency 4 --live-keys 1600
```

| Preset | Logical operations | Selection |
|---|---|---|
| a | 50% reads, 50% updates | Zipfian |
| b | 95% reads, 5% updates | Zipfian |
| c | 100% reads | Zipfian |
| d | 95% reads, 5% inserts | Latest successful inserts first by Zipfian rank |
| e | 95% scans, 5% inserts | Zipfian start, uniform scan length from 1 to 100 |
| f | 50% reads, 50% read-modify-writes | Zipfian |

The presets use deterministic operation counts per complete cycle. D and E seed a new live pool and require `--live-keys`. E needs one ordered bucket and a shared prefix. It lists from the selected key, verifies each returned record up to the requested length or end of the run prefix and excludes unrelated objects. For a live pool without deletes, `--key-order latest` also works with a custom mix. Inserts enter the ranking when they finish successfully.

These profiles approximate the [YCSB S3 workload](https://github.com/brianfrankcooper/YCSB/blob/ae02b31fa7784b3892f121c06638aa0cd972fa06/s3/src/main/java/site/ycsb/db/S3Client.java). They use the SDK and verify generated records. An update reads the entire record before overwriting it with the same seeded payload. Read-modify-write adds a separate initial read. Each composite operation has one latency and includes all transferred record bytes. Scans use paginated prefix listings. The key format, payload generation, selection schedule and wire costs differ from the Java client.

## Warp YAML workloads

Save this as `get.yml` and substitute the address of a test server with an existing bucket.

```yaml
warp:
  api: v1
  benchmark: get
  remote:
    host: ['{{ .Host }}']
    tls: false
    bucket: bench
  params:
    duration: 10s
    concurrent: 4
    objects: 32
    obj:
      size: 4KiB
  advanced:
    rps-limit: 100
```

```sh
s3anvil run-warp get.yml --var Host=127.0.0.1:9000 --preview
s3anvil run-warp get.yml --var Host=127.0.0.1:9000 --max-requests 1032
```

The importer accepts a subset of Warp v1. Use the usual AWS credentials outside the file. Unknown fields, inline credentials, duplicate keys and unsupported template expressions fail before preparation. Some output, analysis, profiling, socket and transport settings have no s3anvil equivalent. The importer accepts those only at their Warp defaults. All nine upstream `yml-samples` files translate once you remove their credentials. An omitted bucket means `warp-benchmark-bucket`, which must already exist. Use simple scalar `{{.Name}}` substitutions, whole sizes with B, KB, MB, GB, KiB, MiB or GiB and whole durations with s, m or h. Files and expanded templates are limited to 1 MiB. A fresh prefix isolates generated objects. Set `io.prefix` to a relative path such as `logs/daily/` to place generated keys below the run and any worker directory. The run deletes generated objects by default. Set `params.keep-data: true` or `params.no-clear: true` to retain the run. Explicit `io.no-prefix: false` partitions ordinary keys by initial worker. Use `io.md5: true` to request Content-MD5.

| Benchmark | Translation |
|---|---|
| get, stat with `params.list-existing: true` | Read existing nonempty objects under the literal `io.prefix`. Set `params.list-flat: true` for direct children only. No preparation or cleanup runs. |
| get, stat | Prepare the specified object count and sample keys with replacement. With `obj.versions` above 1, seed that many versions of each key and read or stat randomly chosen version IDs, verifying each version's payload. Bucket versioning must already be enabled. |
| put | Omit `objects` to write fresh keys. Set `post: true` for signed forms. |
| delete | A single pass uses `batch` keys per request, default 100. An optional `duration` ends the pass early, as in Warp. |
| list | Each operation scans the run prefix using `max-keys` per page. With `obj.versions` above 1, overwrite every key to that many versions and scan with ListObjectVersions. Bucket versioning must already be enabled. |
| mixed, versioned | Set `distribution` to whole weights for get, put, stat and delete. Mixed needs a CLI `--live-keys` limit. Versioned needs bucket versioning. The native schedule is deterministic. |
| zip | Supply `files` and `obj.size`. Upload an archive before timed member reads. The endpoint must support ZIP extraction. |
| multipart | Replace `obj.size` with `obj.parts` and `obj.part-size`. Omit `objects`. Read randomly selected parts after preparation. |

For existing objects, `params.objects` caps the number of records. Zero or omission uses the native limit of one million. With `obj.versions` above 1, each key contributes up to that many versions. GET verifies length and supports random slices on current versions. Fixed-length slices require generated objects. Preview leaves the object count, size and GET payload bound unknown because it sends no S3 requests. Execution checks limits after discovery and before timed reads.

For GET, set `params.range: true` for random slices or `params.range-size: 32B` for fixed-length slices at random offsets. With `params.obj.rand-size: true`, `size: 128B,1KiB` draws logarithmic sizes above 128 bytes and clamps them at 1 KiB. Without randomization, a pair selects its upper value. A histogram such as `size: 128:0,256:1,1024:3` always selects weighted byte ranges, regardless of `rand-size`. Timed runs accept `params.autoterm.enabled`, `dur` and `pct`. The importer accepts the native checksum names under `io.checksum` in either case. Use `io.storage-class` for STANDARD, or GLACIER and DEEP_ARCHIVE on PUT.

Optional settings include `remote.region`, `io.sse-s3-encrypt`, `io.sse-c-encrypt`, `advanced.resolve-host` and `advanced.host-select`. The default Warp mode is `weighed`. It chooses the host with the fewest outstanding requests, breaking ties by earliest last completion. Use `--endpoint-select weighed` for the same behavior in native runs. The other Warp mode, `roundrobin`, rotates by logical request index. These translations use native validation, reporting, checks and load limits.

## Scenarios and agents

`s3anvil run scenario.json` accepts this format. Warm-up results go in a separate subdirectory. With a custom request count, duration or arrival rate, preparation writes the complete dataset before measurements. Put these limits under `dataset.load` using `requests`, `duration_s`, or `rate`.

```json
{
  "version": 1,
  "dataset": {
    "bucket": "bench", "endpoint": "http://127.0.0.1:9000",
    "objects": 100, "size": {"$var": "SIZE"}, "seed": 1, "concurrency": 4,
    "virtual_host": false, "output": ".s3anvil"
  },
  "phases": ["put", "mixed", {"op": "get", "concurrency": 2, "load": {"duration_s": 5}}],
  "warmup": ["get"],
  "cleanup": true
}
```

Run this example with `s3anvil run scenario.json --var SIZE=4096`. A variable reference substitutes a complete JSON value. Use a phase object to override concurrency, replace the dataset's load settings, or assign an `agents` array to a measured or warm-up phase. Use `["local", "local"]` for two local agents.

Use `s3anvil run scenario.json --var SIZE=4096 --preview` to validate and print the ordered stages, shard ownership, endpoints, cleanup scope and workload bounds. The preview reads endpoint files and performs DNS expansion if configured. It creates no output directory, starts no agents and sends no S3 requests. An empty endpoint list means SDK endpoint selection. The generated namespace appears as `{run}`. Check bucket versioning and Object Lock separately because preview cannot inspect server policies.

Use the same limits with preview or execution. Totals include preparation, warm-up, parallel groups, all agents and live pool seeding. An unknown bound appears as `null`. Supplying a limit for an unknown bound rejects the workload before any writes.

| Flag | Scope |
|---|---|
| `--max-requests` | Scheduled logical operations. One operation can use several HTTP requests. Closed-loop duration has no fixed count. |
| `--max-objects` | Logical object writes including overwrites. Every mixed operation that could write counts toward the bound. |
| `--max-bytes` | Logical payload at maximum object size per read, write or copy. Excludes HTTP overhead, retries, listings and cleanup. Compound operations without a proven bound require omitting this limit. |
| `--max-duration` | Seconds from workload startup to cancellation. Draining and cleanup can extend elapsed time. Expiry returns a failure. |

Use a stage such as `{"parallel":[{"op":"get","concurrency":4},{"op":"stat","concurrency":2}]}` to run independent workgroups concurrently after preparation. Each group writes its own result under `stage-N/group-N`. The next stage starts after all groups finish.

Use `--read-scope` and `--write-scope` to sample separate key ranges within a mixed workload. The format is `FIRST-LAST[@FIRST_BUCKET-LAST_BUCKET]` with inclusive, zero-based indices. For four buckets and 16 seeded keys, `--read-scope 0-7@0-1 --write-scope 8-15@2-3` directs reads to the first two buckets and writes to the last two. The JSON load fields are `read_scope` and `write_scope`. Each distributed agent needs at least one key in each scope.

`s3anvil run-cosbench WORKLOAD.xml --endpoint URL` runs the COSBench S3 workflow subset through the same engine. It supports init, preparation, read, write, list and delete workgroups, cleanup and disposal. Use `sizes=c(1)KB` for 1,000-byte objects or `sizes=u(1,3)KB` for a uniform choice of 1,000, 2,000, and 3,000 bytes. Separate workgroups in a stage run concurrently. The runner uses disposable buckets and reads credentials from the AWS provider chain. Use `--agent local` or `--agent user@host` for each measurement agent.

For measurement containers and objects, use `c(2)` for a constant, `u(1,4)` for a uniform draw or `s(1,4)` to cycle through 1, 2, 3 and 4. A histogram such as `h(1|4|80,5|10|20)` picks a weighted range and then draws uniformly within it. The pinned Java implementation includes each cumulative cutoff in the lower band, giving this example 81 and 19 tickets. Preparation and writes can also use `sizes=s(1,3)KB` or `sizes=h(1|4|80,5|10|20)KB`. Native sizes stay fixed per key for read verification.

Each workgroup can specify one range per operation type. LIST without `objects` pages through the run prefix in the selected container. With `objects` it lists the selected key prefix, which can be empty. DELETE removes the selected key. Reads of deleted keys fail until the key is written again. Groups using sequential or histogram key selectors, LIST, DELETE or ramps share their target ranges across agents. Each agent advances a separate cursor per operation.

For a timed workgroup, `rampup="2" runtime="10" rampdown="1"` keeps workers active for 13 seconds. Only requests that start and finish within the middle ten seconds contribute to the measurement. Errors outside that window still fail the run.

Delay stages and `closuredelay` become a pause before the next working stage, the same as the native `--pause SECONDS` load option. Delays after the last measurement stage only postpone cleanup, so the native runner skips them and says so on stderr. Driver runs honor them. `hashcheck` may be `true` or `false`, but s3anvil verifies payloads either way. Stage and work `<storage>` elements must repeat the workload storage exactly. With these rules, the pinned `release/conf` samples translate once you switch their storage to S3.

A COSBench measurement workgroup can replace `runtime` with `totalOps`, `totalBytes` or both. The translator divides limits by worker count, discards remainders and rounds each worker's byte target up to a whole object. Byte limits require fixed nonempty objects and read or write operations only. When both apply, the smaller request count wins.

Run `s3anvil serve-cosbench --endpoint URL` to accept submissions from the original COSBench `cli.sh` on `127.0.0.1:19088`. The CLI's `submit`, `info`, and `cancel` commands work with one active S3 workload at a time. The controller starts each workload with its configured endpoint, credentials, and agents. Cancellation preserves partial reports and runs scoped cleanup.

To use legacy COSBench Java drivers instead of s3anvil agents, pass `run-cosbench --driver URL` once per driver, such as `--driver http://127.0.0.1:18088/driver`. s3anvil acts as the controller. It splits each workgroup's workers across drivers, sends missions with a fresh bucket prefix, polls them and saves every snapshot as `driver-N.json`. A failure or interrupt aborts the stage's missions and still runs cleanup and disposal. Missions carry the XML credentials, so nonlocal drivers require HTTPS. [COSBench CLI](https://github.com/intel-cloud/cosbench/blob/68ffaa90e170f87a70c09b5ae187b640eb040264/release/cli.sh)

Use `"managed_buckets": 2` in the dataset in place of `bucket` and `additional_buckets` to create two disposable buckets for the run. The same option is available as `--managed-buckets 2` in `bench put`. With scenario cleanup enabled, s3anvil deletes its keys and removes the buckets after the last stage or a phase failure. `clean RUN` can resume cleanup. If another process writes keys outside the run prefix, bucket deletion fails and preserves those objects.

Use `bench bucket-acl-get RUN` to read bucket ACLs. `bench bucket-tagging RUN` sets and verifies the run tag on disposable buckets.

Use `--start-at` with an RFC 3339 timestamp on a measured phase, or set `start_at` on a scenario phase. Allow time for preparation and agent startup. Each agent waits for the specified time after the coordinator releases the ready barrier. Late preparation fails. The distributed summary reports the largest local `start_delay_us` and excludes the scheduled wait from elapsed time. Synchronize host clocks separately. With multiple agents, `--max-start-skew-ms 500` fails the phase if the difference between the earliest and latest reported start exceeds 500 ms or an agent omits its timestamp. The report retains completed work and shows `agent_start_spread_us` when available. This spread includes clock error.

For remote execution, pass `--agent user@host` for each SSH host. Each host needs the same s3anvil executable on its PATH, a configured SSH host key, credentials, and connectivity to the endpoint in the manifest. The coordinator waits for every agent before releasing the start barrier. Agents use disjoint key sets and split the total concurrency and arrival budget. The combined result includes unaccounted operations if an agent loses its result. Interrupting the coordinator closes each agent's input, so agents stop and send back partial results.

To combine repeated runs on the same dataset, use `s3anvil merge FIRST.json SECOND.json > MERGED.json`. Merge adds the elapsed times and histogram counts so `analyze` reports percentiles across the combined operations. Use one result from each measured run.

With `distributed --trace`, agents stage compressed trace files on temporary storage. The coordinator collects them after all agents have reported, outside the measured interval. Files in the run directory share the summary's `trace_id`. Each distributed filename ends in a shard number and a file index. Interrupted runs can still return traces for completed operations.

## Tenant workloads and cost previews

Save a JSON array in `tenants.json`. Paths are relative to that file. Each tenant has its own SDK credential profile, request count, concurrency, optional rate and optional byte ceiling.

```json
[
  {"name":"reader","profile":"read","run":"source","op":"get","requests":100,"concurrency":2,"rate":20},
  {"name":"writer","profile":"write","run":"template","op":"put","requests":20,"concurrency":1,"max_bytes":1048576}
]
```

Run `s3anvil tenants tenants.json --preview --max-requests 120 --max-bytes 8388608` to check the combined limits. Remove `--preview` to run the jobs together. GET, range and stat use the named datasets. PUT uses a new run prefix in an existing bucket and cleans up afterward. Byte bounds use each dataset's largest object. The last output line summarizes each tenant.

For an offline estimate, add `--preview --prices prices.json` to `run` or `run-warp`. Supply all four rates and assumptions in a single currency. These example numbers are arbitrary.

```json
{"per_1000_requests":0.005,"per_gib_transferred":0.08,"per_gib_month":0.02,"retention_hours":24}
```

`estimated_cost` uses the logical request and payload bounds and charges every write for the full retention interval using a 730-hour month. Unknown bounds yield null estimates. The estimate leaves out service-specific fees, retries, cleanup and wire overhead.

## Inspecting request traces

```sh
s3anvil analyze-trace RUN/trace-UUID-*.tsv.zst --op get --series-ms 1000
s3anvil analyze-trace warp.csv.zst --client CLIENT --from-us 5000000 --details
```

Pass raw worker traces from the same phase or Warp TSV files. Use `--endpoint`, `--op`, `--min-bytes`, `--max-bytes`, `--from-us` and `--until-us` to filter requests. Start is inclusive and end is exclusive. Native timestamps are relative to phase start. Warp uses the earliest start across inputs before filtering. CSV totals count completed bytes and latency for successful requests only. Interval output omits empty buckets. Detail rows follow input order and omit object names, client IDs, endpoint addresses and raw errors. Aggregated reports cannot reconstruct individual requests.

## Replaying a trace

```sh
s3anvil replay RUN/trace-UUID-*.tsv.zst --target RUN --preview
s3anvil replay warp.csv.zst --target RUN --speed 2 --concurrency 8 --max-bytes 1073741824
```

Use a writable fixed-size run in an existing bucket as the connection and data template. Replay always creates a fresh run ID. It maps source keys to numbers, seeds keys needed before the first write, then schedules requests from the earliest timestamp. A speed of 2 halves the arrival intervals. One worker handles each key in timestamp order. Keys sharing a worker may delay one another. The summary records the maximum start delay. Replay checks generated payloads and cleans its prefix after success, failure or a first interrupt. Use `s3anvil clean NEW_RUN` if cleanup fails.

Supply raw traces from one phase. Successful single-key PUT, GET, HEAD/STAT and DELETE are supported. Native DeleteObjects traces also support disjoint batches with recorded counts and strides, including a short final batch. Use a single target bucket. Ranges need a native trace with the original offset. Full reads and writes must match the target size. Preview validates the schedule offline. The defaults for `--max-requests` and `--max-objects` are one million each. The byte limit includes seeds and counts logical payloads. The new run's `replay/events.json` contains per-worker events with mapped keys and relative start times in nanoseconds. `replay/summary.json` records the outcome. Neither file includes source object names.

For recorded read failures, supply `--failure-status 404` or another expected HTTP error status. Each failed GET, stat or range row must produce that status. An initial missing-key read skips seeding for 404. Failed full reads reserve the template object size and failed ranges require a known nonzero length and offset. A matching rejection counts as a successful replay check. Replay rejects failed mutations because their side effects are unknown.

On request failure, `replay/failure.json` records the mapped event, seed, worker, destination, expected result and diagnostic, including HTTP status and S3 request ID when available. Pass `--minimize` to retry the failing event after cleanup, then include one more preceding event per attempt. Retries preserve worker assignments, relative times and required seed writes. If those windows fail to reproduce the error, the search also includes later requests that could overlap the failure. After a match, it tries removing individual events while retaining the failure. This bounded search can leave redundant events. Use `--minimize-window 16` to raise the default of eight events. The maximum is 256. The tool skips windows that would exceed the request or byte budgets or whose scheduled duration exceeds the remaining time in a one-minute retry period. A running request can finish after that period. A reproduction requires the same failing event, HTTP status and diagnostic. The saved window may omit dependencies outside the search range.

## Checking raw TCP throughput

Run the receiver on a trusted network, then start the sender on a second host. Replace the example address with the receiver's IP and port.

```sh
s3anvil netbench receive 192.0.2.10:9001 --connections 4 --bytes 67108864
s3anvil netbench send 192.0.2.10:9001 --connections 4 --bytes 67108864
```

The receiver prints its listening address as JSON. Use port 0 for an ephemeral port. The listener accepts one sender host, checks the requested connection count and bytes per connection, then exits after the transfer. Each stream returns its received byte count. Both hosts report aggregate payload bytes, elapsed seconds and bytes per second. Timing excludes connection setup. The sender waits for the byte counts before stopping its clock. The default 60-second `--timeout-s` includes setup.

This is unencrypted, unauthenticated TCP with synthetic payloads. It does not use S3 credentials, HTTP or storage. Keep the results separate from S3 throughput.

## Finding a sustainable load

```sh
s3anvil sweep RUN --op get --concurrency 4,16 --rates 100,500,1000 --duration 30 \
  --max-p99-us 20000 --max-miss-pct 0.1
```

Add one `--agent` per host to distribute each trial. The concurrency and rate apply across all agents. With a missing agent or a failed trace transfer the trial is incomplete and the series fails without recording that point as a server capacity limit. Each trial links to the underlying result file.

Each worker count gets an increasing series of offered rates. Omit `--rates` to scan concurrency in closed loop. Each series stops at its first failing point and retests the last pass and first failure if present. A changing verdict or no passing point returns failure. A pass at the largest tested value leaves the upper limit unknown. The search covers only the supplied settings. Failed requests as a percentage of starts and missed arrivals as a percentage of scheduled operations each default to a zero limit. Use `--max-error-pct` and `--max-miss-pct` to set them. Trials use local read operations and save standard reports. The final JSON under `RUN/sweeps/` links the reports, settings and retest outcomes.

For a linear ramp use `bench get RUN --rate 50 --end-rate 500 --duration 60`. An end rate of zero drains the offered load gradually. The scheduled count is the duration times the mean of the two rates, rounded up. Use `--burst-size 8` to group adjacent arrivals at the first arrival time of each group. This works with constant rates and ramps. Agent counts and worker counts do not multiply the global rate. Missed arrivals remain visible. In scenarios set `end_rate` and `burst_size` under `load` and follow the ramp with a steady soak or a lower recovery rate.

Use `--rate N --poisson` to draw exponential time gaps independently per worker with a combined mean rate of N operations per second. Fixed-duration runs have a variable request count. Repeat with the same seed, worker count and partition to reproduce the intended arrivals. A worker counts an arrival as missed if it is still busy at that time.

## Report server, Prometheus and InfluxDB export

Scrape `/metrics` on the report server for saved totals by phase and operation. The invalid-report gauge counts files excluded from totals. For live local measurements run `s3anvil --prometheus-listen 127.0.0.1:9108 bench get RUN --duration 60`. The process prints its metrics URL to stderr. Gauges count successes, errors and payload bytes for the workload, combining mixed suboperations. Labels exclude keys, run IDs and endpoint URLs. Use a private listener because these HTTP endpoints have no authentication.

Run `s3anvil serve RUN` and open the printed URL to inspect saved results. The browser refreshes the table as phases finish. `--listen` defaults to `127.0.0.1:7762`.

Run `s3anvil export-influx RESULT.json` to print an InfluxDB line protocol point. Pass `--endpoint URL --org NAME --bucket NAME` and set `INFLUX_TOKEN` to write the point to InfluxDB v2. The point uses the result file's modification time.

Set `INFLUX_ENDPOINT`, `INFLUX_ORG`, `INFLUX_BUCKET` and `INFLUX_TOKEN` to stream counters with `--influx` during a phase. Each agent writes successful operations, failed operations and bytes in roughly one-second intervals, including a final partial interval. Failed writes go to stderr. Configure the destination on each remote agent.

## Verify the build

The release gate runs formatting, Clippy, unit tests and every integration fixture against the release executable. It stops at the first failure. Use `ICEBERG_PYTHON` to select the interpreter with PyIceberg and PyArrow. The gate needs Linux. Its full-disk check mounts a small tmpfs in a private namespace with `unshare`.

Use `S3ANVIL_BIN=target/release/s3anvil python3 tests/providers.py --help` for acceptance checks against an existing S3 Express bucket, an archive-capable bucket, a bucket with KMS access, or an Iceberg catalog with view and server-side planning support.

For KMS use `kms --bucket BUCKET --key-id ARN --wrong-key-id OTHER_ARN`. The test writes one 4 KiB object under a fresh prefix with the requested key. It checks GET and HEAD and then changes only the expected key in a temporary local manifest. The negative read must report a key mismatch. It does not attempt to decrypt with another key or validate denied KMS permissions.

On Linux, set `ICEBERG_REFERENCE_JAR` to the Apache Iceberg REST fixture JAR to include a reference-catalog round trip in the release gate. Use `ICEBERG_JAVA` to select the Java executable. The fixture runs in a private loopback network with a disposable Objelith warehouse.

Set `MOTO_ARCHIVE_IMAGE` to a locally available Moto server image to include an emulated Glacier upload and restore in the gate. The fixture binds to loopback and checks that the object is unreadable before restore and matches the seeded bytes afterward. The verified Linux amd64 image is `ghcr.io/getmoto/motoserver@sha256:1f9ebe4431bddafd6fbca49d5244a08f180635cf11e9e7c8373bf8b5407ba2bc`. [Moto server documentation](https://docs.getmoto.org/en/latest/docs/server_mode.html#run-using-docker)

Set `S3ANVIL_TEST_SSH=1` to also run an authenticated loopback agent. This needs an OpenSSH client and a host that can start a disposable `sshd` with the current account. The test checks start spread, steady-state termination, first-byte timing, trace transfer and a shared multipart upload with one local worker and one SSH agent.

Set `HSBENCH_BIN` to an executable built from the [pinned HSBench source](https://github.com/markhpc/hsbench/blob/defdeb625939e20edf8d66da86a5a826646d364a/hsbench.go) to compare ordered bucket cycles. The fixture uses disposable buckets on loopback. It checks long prefixes, two-key LIST pages, CSV totals, cancellation and cleanup. Without the binary, it runs the native scenario and checks the independent inventory and server request counts.

Set `COSBENCH_REFERENCE_CLI` to the original `release/cli.sh` from the pinned COSBench checkout to include controller interoperability against Objelith. With `ICEBERG_JAVA` also set to the Java executable in a JDK, the fixtures parse generated missions with the pinned Castor resolver and compile the Java driver service and S3 adapter. A loopback HTTP server runs the original mission handlers against Objelith.

```sh
python3 tests/release.py
```

For a shorter check against Objelith and the local HTTP fixtures, run the following commands.

```sh
cargo build --locked
python3 tests/objelith.py
python3 tests/restore.py
python3 tests/report.py
```

The integration test starts the sibling checkout's release binary on loopback with temporary storage and disposable credentials. It uses curl, OpenSSL and zstdcat. Override its location with `OBJELITH_BIN`. Set `S3ANVIL_BIN` to test a different s3anvil build.

Set `SILO_BIN` to a compatible Silo executable and run `python3 tests/silo.py` to check the archive extensions and profiling against a real server. Run `tests/iceberg_data.py` with a Python environment containing PyIceberg and PyArrow to verify the Iceberg files independently.

Run `python3 tests/tier_restore.py` with `SILO_BIN` and `MCLI_BIN` to verify lifecycle transition, restore completion, and readback using Silo and an Objelith-backed cold tier.

Import Warp raw request traces or v2 aggregate JSON, including Zstandard-compressed files, with `s3anvil import-warp FILE`. Raw traces yield per-operation latency percentiles and an `error_counts` breakdown for recognized S3 and connection errors. Unrecognized failures count as `other`. Aggregate imports preserve the source totals.

Use `s3anvil merge-warp --output merged.csv.zst FIRST.csv.zst SECOND.csv.zst` to sort and combine raw Warp captures before analyzing them with either tool. The merge assigns each input its own thread range and preserves timestamps and request fields. Large merges spill sorted chunks to disk beside the output. Use `.zst` for compressed output.

Merging filters sensitive diagnostic messages and rejects recognized credentials and signed URLs in raw labels. The command keeps object names and other identifiers. Check captures for confidential names before sharing them.

For overlapping v2 aggregates, use `s3anvil merge-warp --output merged.json.zst FIRST.json.zst SECOND.json.zst`. The output retains per-client request statistics and sums totals and aligned throughput buckets. Aggregate merges require distinct client IDs. Use raw traces when the time grids differ or when you need exact percentiles across all clients.

Build s3anvil in release mode and run the paired comparison on Linux with curl, zstdcat and taskset.

```sh
TMPDIR="$PWD/target" python3 benchmarks/objelith-warp.py --warp /path/to/warp --out results.json
```

The script measures 4 KiB GET and PUT, a 1 MiB mixed workload, 4 KiB churn with deletes and 64 MiB multipart uploads. Both clients get five-second windows. It warms each client once, alternates the order across five measured pairs, and pins clients to one logical CPU. Use `--isolate-server` to run Objelith on the other available CPUs. Each sample records process CPU time and peak RSS. The multipart comparison counts completed objects on the server and records Warp's part latency separately from s3anvil's full-upload latency.

Use `--only get-4KiB --concurrency 64` to compare both clients with 64 workers on the GET workload.

The [coverage table](docs/coverage.md) lists each capability and the test behind it. The [paired Objelith results](docs/performance.md) compare throughput, latency, CPU and memory with Warp, including the cases where Warp wins.

## License

[Apache License 2.0](LICENSE)
