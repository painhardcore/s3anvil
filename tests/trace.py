import csv
from pathlib import Path
import subprocess
import tempfile

from objelith import CLI


def analyze(*args, error=None):
    result = subprocess.run([CLI, "analyze-trace", *args], text=True, capture_output=True, timeout=5)
    assert "private" not in result.stdout, result
    if error:
        assert result.returncode and error in result.stderr, result
        return
    assert result.returncode == 0, result
    return list(csv.DictReader(result.stdout.splitlines()))


with tempfile.TemporaryDirectory() as work:
    native = Path(work)/"native.tsv"
    native.write_text("index\tkey_index\top\tstart_us\tlatency_us\tbytes\tstatus\tendpoint\tdispatch_us\tfinish_us\tttfb_us\n"
                      "1\t1\tGet\t2100\t30\t8\tok\tprivate\t2102\t2130\t10\n"
                      "0\t0\tGet\t100\t20\t0\terror\tprivate\t101\t120\t\n")
    compressed = Path(work)/"native.tsv.zst"
    compressed.write_bytes(subprocess.check_output(["zstd", "-qc", native]))
    rows = analyze(compressed, "--series-ms", "1")
    assert [row["start_us"] for row in rows] == ["0", "2000"]
    assert rows[0]["failed"] == "1" and rows[1]["latency_max_ns"] == "30000"
    details = analyze(native, "--details", "--from-us", "2100", "--endpoint", "private", "--min-bytes", "8")
    assert len(details) == 1 and details[0]["ttfb_ns"] == "10000"
    assert details[0]["dispatch_ns"] == "2102000" and details[0]["finish_ns"] == "2130000"
    warp = Path(work)/"warp.tsv"
    warp.write_text("idx\top\tn_objects\tclient_id\tendpoint\tbytes\terror\tstart\tend\tduration_ns\n"
                    "7\tGET\t1\tprivate\thost\t8\t\t2026-01-01T00:00:02Z\t2026-01-01T00:00:02.000001Z\t1000\n"
                    "5\tGET\t1\tother\thost\t0\tprivate\t2026-01-01T00:00:00Z\t2026-01-01T00:00:01Z\t1000000000\n")
    row, = analyze(warp, "--client", "private", "--op", "get", "--details", "--max-bytes", "8")
    assert row["index"] == "7" and row["start_ns"] == "2000000000"
    assert analyze(warp, "--until-us", "2000000")[0]["failed"] == "1"
    analyze(native, warp, error="cannot combine")
    analyze(native, "--op", "put", error="no matching")
    analyze(Path(work)/"result.json", error="raw traces required")
    source = Path(work)/"raw.csv"
    output = Path(work)/"merged.csv"
    columns = "idx thread op client_id n_objects bytes endpoint file error start first_byte last_byte end duration_ns cat".split()
    row = ["1", "0", "GET", "c1", "1", "0", "local", "key", "Bearer private",
           "2026-01-01T00:00:00Z", "", "", "2026-01-01T00:00:01Z", "1000000000", "0"]

    def merge(values):
        source.write_text("\t".join(columns)+"\n"+"\t".join(values)+"\n")
        return subprocess.run([CLI, "merge-warp", source, source, "--output", output],
                              text=True, capture_output=True, timeout=5)

    for name in ["op", "client_id", "endpoint", "file", "cat"]:
        fields = row.copy()
        fields[columns.index(name)] = "https://example.invalid/?X-Amz-Signature=private"
        result = merge(fields)
        assert result.returncode and "sensitive" in result.stderr and "private" not in result.stderr, result
        assert not output.exists()
    assert merge(row).returncode == 0
    assert "private" not in output.read_text() and output.read_text().count("redacted") == 2

print("Native and Warp trace filter, timing and CSV checks passed")
