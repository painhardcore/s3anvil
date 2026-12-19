from datetime import datetime
import json
import math
import statistics
import sys

from warp_measure import phase_resources


def require(condition, message):
    if not condition:
        raise ValueError(message)


def warp_sample(data, size, objects, part_size=None):
    total = data["total"]
    requests = total["total_requests"]
    elapsed = (datetime.fromisoformat(total["end_time"]) -
               datetime.fromisoformat(total["start_time"])).total_seconds()
    require(requests > 0 and not total["total_errors"] and elapsed > 0, "invalid Warp run")
    latencies = {}
    for op, stats in data["by_op_type"].items():
        clients = stats["requests_by_client"]
        require(len(clients) == 1, f"{op} needs one Warp client")
        segments = next(iter(clients.values()))
        if isinstance(segments, list):
            require(segments, f"{op} has no latency segments")
            if len(segments) > 1:
                latencies[op] = dict(successful=stats["total_requests"], p50_ms=None, p95_ms=None, p99_ms=None,
                                     segments=[{k: v for k, v in item["single_sized_requests"].items()
                                                if k.startswith("dur_") and k.endswith("_millis")}
                                               for item in segments])
                continue
            segments = segments[0]
        single = segments["single_sized_requests"]
        percentiles = single.get("dur_percentiles_millis")
        latencies[op] = dict(successful=stats["total_requests"],
                             p50_ms=single.get("dur_median_millis"),
                             p95_ms=percentiles[95] if percentiles else None,
                             p99_ms=single.get("dur_99_millis"))
    require(sum(s["successful"] for s in latencies.values()) == requests,
            "Warp operation counts disagree")
    payloads = sum(stats["successful"] for op, stats in latencies.items()
                   if op in ("GET", "PUT", "PUTPART"))
    require(total["total_bytes"] == payloads * (part_size or size), "Warp byte count mismatch")
    if part_size:
        require(objects > 0 and objects * size <= total["total_bytes"],
                "invalid completed multipart object count")
    elif set(latencies) == {"PUT"}:
        require(objects == requests, "Warp PUT inventory mismatch")
    completed = objects if part_size else requests
    return dict(successful=completed, errors=0, elapsed_s=elapsed,
                bytes=completed * size if part_size else total["total_bytes"], recorded_warp_requests=requests,
                transferred_bytes=total["total_bytes"], latency=latencies)


def anvil_sample(data, size):
    completed = data["successful"]
    counts = {key: data[key] for key in ("scheduled", "started", "successful", "failed", "cancelled",
                                           "missed", "unaccounted", "interrupted")}
    require(completed > 0 and data["scheduled"] == data["started"] == completed and
            not any(data[k] for k in ("failed", "cancelled", "missed", "unaccounted",
                                      "interrupted", "first_error")), f"incomplete s3anvil run {counts}")
    require(data["retried"] == 0, "unexpected retry in paired run")
    operations = data.get("by_op", {data["op"]: data})
    payloads = sum(stats["successful"] for op, stats in operations.items()
                   if op in ("get", "put", "multipart-put"))
    require(data["bytes"] == payloads * size, "s3anvil byte count mismatch")
    require(sum(s["successful"] for s in operations.values()) == completed,
            "s3anvil operation counts disagree")
    latencies = {op.upper(): dict(successful=s["successful"],
                                  **{f"p{q}_ms": s[f"p{q}_us"] / 1000 for q in (50, 95, 99)})
                 for op, s in operations.items()}
    parts = data.get("upload_parts")
    extra = {}
    if parts:
        extra["upload_parts"] = dict(successful=parts["successful"],
                                     **{f"p{q}_ms": parts[f"p{q}_us"] / 1000 for q in (50, 95, 99)})
    return dict(successful=completed, errors=0, elapsed_s=data["elapsed_s"], **extra,
                bytes=data["bytes"], retried=data["retried"], latency=latencies)


def spread(values):
    return dict(median=statistics.median(values), min=min(values), max=max(values))


def validate_sample(row, settings):
    require(row["successful"] > 0 and row["errors"] == 0 and row["elapsed_s"] > 0,
            "incomplete sample")
    require(row.get("retried", 0) == 0, "unexpected retry in paired run")
    if "resource_samples" in row or "phase_resources" in row:
        require(phase_resources(row) == row["phase_resources"], "phase resources disagree with raw samples")
    latency = row["latency"]
    require(latency and all(stats["successful"] > 0 for stats in latency.values()),
            "missing operation counts")
    populations = list(latency.values())
    if parts := row.get("upload_parts"):
        require(row["tool"] == "anvil" and set(latency) == {"MULTIPART-PUT"} and
                parts["successful"] == row["successful"] * math.ceil(settings["size"] / settings["part_size"]),
                "inconsistent completed part count")
        populations.append(parts)
    for stats in populations:
        values = [stats[key] for key in ("p50_ms", "p95_ms", "p99_ms") if stats[key] is not None]
        require(all(math.isfinite(value) and value >= 0 for value in values) and values == sorted(values),
                "invalid latency distribution")
    counts = {op: stats["successful"] for op, stats in latency.items()}
    require(sum(counts.values()) == row.get("recorded_warp_requests", row["successful"]),
            "saved operation counts disagree")
    require(isinstance(settings.get("size"), int) and settings["size"] > 0 and settings.get("operations"),
            "missing workload geometry")
    size = settings["size"]
    if "PUTPART" in counts:
        require(row["tool"] == "warp" and set(counts) == {"PUTPART"}
                and settings["operations"] == {"MULTIPART-PUT": 1}
                and counts["PUTPART"] * settings["part_size"] == row["transferred_bytes"]
                and row["bytes"] == row["successful"] * size <= row["transferred_bytes"],
                "inconsistent multipart accounting")
    else:
        require(counts.keys() <= settings["operations"].keys(), "unexpected operation")
        payloads = sum(counts.get(op, 0) for op in ("GET", "PUT", "MULTIPART-PUT"))
        require(row["bytes"] == payloads * size and sum(counts.values()) == row["successful"],
                "invalid completed payload bytes")


def summarize(samples, settings):
    grouped = {name: {} for name in settings}
    for row in samples:
        runs = grouped[row["workload"]].setdefault(row["pair"], {})
        require(row["tool"] in ("warp", "anvil") and row["tool"] not in runs,
                "duplicate or unknown client in pair")
        validate_sample(row, settings[row["workload"]][row["tool"]])
        stats = dict(ops_s=row["successful"] / row["elapsed_s"],
                     bytes_s=row["bytes"] / row["elapsed_s"],
                     cpu_us_per_op=1e6 * row["process_cpu_seconds"] / row["successful"],
                     peak_rss_kib=row["peak_rss_kib"])
        require(all(math.isfinite(v) and v > 0 for v in stats.values()), "invalid sample metric")
        populations = row["latency"].copy()
        if "upload_parts" in row:
            populations["COMPLETED-PUTPART"] = row["upload_parts"]
        for op, latency in populations.items():
            for field in ("p50_ms", "p95_ms", "p99_ms"):
                if latency[field] is not None:
                    stats[f"{op}.{field}"] = latency[field]
        runs[row["tool"]] = stats

    result = {}
    for name, pairs in grouped.items():
        require(pairs and set(pairs) == set(range(1, len(pairs) + 1))
                and all(len(pair) == 2 for pair in pairs.values()), "incomplete pairs")
        entry = result[name] = dict(pairs=len(pairs))
        for tool in ("warp", "anvil"):
            rows = [pair[tool] for pair in pairs.values()]
            entry[tool] = {key: spread([r[key] for r in rows])
                           for key in sorted(set.intersection(*(set(r) for r in rows)))}
        a, b = settings[name]["anvil"], settings[name]["warp"]
        differences = sorted(k for k in a.keys() | b.keys() if a.get(k) != b.get(k))
        paced = isinstance(a.get("rate"), int)
        if paced and b.get("rate") == a["rate"]:
            require(a["rate"] > 0 and a.get("latency_origin") == "scheduled arrival"
                    and b.get("latency_origin") == "after limiter", "invalid paced latency origins")
            differences.remove("latency_origin")
            entry["latency_origins"] = {tool: settings[name][tool]["latency_origin"] for tool in ("anvil", "warp")}
            if any(abs(client["ops_s"] / a["rate"] - 1) > 0.01 for pair in pairs.values() for client in pair.values()):
                differences.append("delivered rate")
        if differences:
            entry["incompatible"] = differences
            continue
        ratios = entry["anvil_vs_warp"] = {}
        for key in sorted(entry["anvil"].keys() & entry["warp"].keys()):
            if paced and key.endswith("_ms"):
                continue
            if all(pair["warp"][key] > 0 for pair in pairs.values()):
                ratios[key] = spread([pair["anvil"][key] / pair["warp"][key]
                                      for pair in pairs.values()])
        unpaired = entry["anvil"].keys() ^ entry["warp"].keys()
        if paced:
            unpaired.update(key for key in entry["anvil"].keys() & entry["warp"].keys() if key.endswith("_ms"))
        entry["unpaired_metrics"] = sorted(unpaired)
    return result


if __name__ == "__main__":
    with open(sys.argv[1]) as source:
        report = json.load(source)
    if "warmup_samples" in report:
        expected = {(name, tool) for name in report["workloads"] for tool in ("warp", "anvil")}
        for row in report["warmup_samples"]:
            key = row["workload"], row["tool"]
            require(key in expected, "duplicate or unexpected warm-up")
            expected.remove(key)
            validate_sample(row, report["settings"][key[0]][key[1]])
        require(not expected, "missing warm-up")
    summary = summarize(report["samples"], report["settings"])
    require(report["complete"] and set(report["workloads"]) == set(summary) and
            all(entry["pairs"] == report["requested_pairs"]
                                        for entry in summary.values()), "incomplete capture")
    require(summary == report["summary"], "saved summary disagrees with raw samples")
    print(json.dumps(summary, indent=2))
