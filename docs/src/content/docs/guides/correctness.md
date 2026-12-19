---
title: Check correctness
description: Look for wrong bytes, stale reads, torn writes and API differences.
---

A fast server that sometimes returns the wrong data is not fast. These commands look for that.

| Question | Command |
|---|---|
| Is every object intact? | `s3anvil test RUN` |
| Does the listing show exactly the right keys? | `s3anvil bench list-scan RUN` |
| Do reads ever see half of an overwrite? | `s3anvil bench atomic RUN --atomic-overlap` |
| Do all nodes agree after concurrent writes? | `s3anvil atomic-pool RUN --keys 16 --rounds 10` |
| Does a long random history behave like S3? | `s3anvil model RUN --steps 1000 --keys 20` |
| Do two servers behave the same? | `s3anvil differential RUN_A RUN_B` |
| Are conditional writes and copies right? | `s3anvil suite RUN --extended` |

`list-scan` expects only the run's original objects. Run it before commands that add or delete keys, such
as `suite`, `atomic` and `delete`.

## Concurrent overwrites

```sh
s3anvil bench atomic $RUN --atomic-overlap --atomic-rounds 3 --concurrency 8
```

Each probe writes an object, then starts two PUTs, a GET and a HEAD on the same key at once. A read
during the race may see any complete version, but never a mixture. Afterward HEAD, GET and LIST must
agree on one of the new versions.

On a cluster, create the run with one `--peer-endpoint URL` per extra node. The checks then read
through other nodes too. `--observe-endpoint URL` sends all checking reads to one chosen node.

## Random histories

`model` generates PUT, GET, HEAD, range, COPY, DELETE and LIST calls from a seed and checks every
answer against an in-memory model. The same seed gives the same history, so failures repeat.

`differential` replays one history on two servers and reports the first difference. Use
`--profile` and `--candidate-profile` when the servers need different credentials. Both commands use
fresh prefixes and clean up.

## Test your monitoring with fake faults

Check that your alerts, budgets and retries work before you need them:

```sh
s3anvil bench get $RUN --fault throttle --fault-every 3 --read-retries 2
```

Faults happen in the client: `reset`, `throttle`, `timeout` (needs `--request-timeout-ms`) and
`corrupt`, which flips a byte after download. `--fault-attempts` sets how many attempts fail.
