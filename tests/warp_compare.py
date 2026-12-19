from pathlib import Path
import subprocess
import tempfile
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
from warp_compare import anvil_sample, summarize, warp_sample
from warp_measure import phase_resources, run_client


class PairedComparison(unittest.TestCase):
    def setUp(self):
        self.work = dict(key_lifecycle="fresh", verification="length", duration_s=5, warmup_s=5,
                         part_size=8, signing="SigV4", unit="object", checksum="CRC32")
        self.settings = {"multipart": {"anvil": self.work.copy(), "warp": self.work.copy()}}
        for config in self.settings["multipart"].values():
            config.update(size=64, operations={"MULTIPART-PUT": 1})
        raw = dict(workload="multipart", pair=1, process_cpu_seconds=2, peak_rss_kib=8192)
        warp = warp_sample(dict(
            total=dict(total_requests=19, total_errors=0, total_bytes=152,
                       start_time="2026-01-01T00:00:00Z", end_time="2026-01-01T00:00:05Z"),
            by_op_type={"PUTPART": dict(total_requests=19, requests_by_client={
                "worker": [dict(single_sized_requests=dict(dur_99_millis=12))]})}), 64, 2, 8)
        self.data = dict(op="multipart-put", successful=3, scheduled=3, started=3, bytes=192,
                         failed=0, cancelled=0, missed=0, unaccounted=0, interrupted=False,
                         first_error=None, retried=0, elapsed_s=5, p50_us=150, p95_us=300, p99_us=400)
        self.samples = [dict(raw, tool="warp", **warp), dict(raw, tool="anvil", **anvil_sample(self.data, 64))]

    def test_completed_objects_and_distinct_latency_units(self):
        summary = summarize(self.samples, self.settings)["multipart"]
        self.assertAlmostEqual(summary["anvil_vs_warp"]["ops_s"]["median"], 1.5)
        self.assertEqual(self.samples[0]["bytes"], 128)
        self.assertEqual(self.samples[0]["transferred_bytes"], 152)
        self.assertNotIn("PUTPART.p99_ms", summary["anvil_vs_warp"])
        self.assertIn("MULTIPART-PUT.p99_ms", summary["unpaired_metrics"])
        self.assertNotIn("PUTPART.p95_ms", summary["warp"])

    def test_completed_part_timings_are_distinct_from_all_attempted_parts(self):
        parts = dict(successful=24, p50_us=50, p95_us=100, p99_us=200)
        self.samples[1].update(anvil_sample(dict(self.data, upload_parts=parts), 64))
        summary = summarize(self.samples, self.settings)["multipart"]
        self.assertIn("COMPLETED-PUTPART.p99_ms", summary["unpaired_metrics"])
        self.samples[1]["upload_parts"]["successful"] -= 1
        with self.assertRaisesRegex(ValueError, "completed part count"):
            summarize(self.samples, self.settings)

    def test_incompatible_settings(self):
        for key in self.work:
            with self.subTest(key=key):
                self.settings["multipart"]["anvil"] = dict(self.settings["multipart"]["warp"], **{key: "mismatch"})
                result = summarize(self.samples, self.settings)["multipart"]
                self.assertEqual(result["incompatible"], [key])
                self.assertNotIn("anvil_vs_warp", result)

    def test_multiple_latency_segments_keep_totals_without_averaging_quantiles(self):
        segments = [dict(single_sized_requests=dict(dur_99_millis=i)) for i in [3, 10]]
        row = warp_sample(dict(
            total=dict(total_requests=19, total_errors=0, total_bytes=152,
                       start_time="2026-01-01T00:00:00Z", end_time="2026-01-01T00:00:20Z"),
            by_op_type={"GET": dict(total_requests=19, requests_by_client={"a": segments})}), 8, 1)
        self.assertEqual(row["successful"], 19)
        self.assertIsNone(row["latency"]["GET"]["p99_ms"])
        self.assertEqual(len(row["latency"]["GET"]["segments"]), 2)

    def test_paced_get_requires_matching_delivery_and_separate_clocks(self):
        samples = []
        settings = {"get": {}}
        for tool, origin in [("anvil", "scheduled arrival"), ("warp", "after limiter")]:
            settings["get"][tool] = dict(size=64, operations={"GET": 1}, rate=100, latency_origin=origin)
            samples.append(dict(tool=tool, workload="get", pair=1, elapsed_s=5, successful=500, bytes=32000,
                                errors=0, peak_rss_kib=4096, process_cpu_seconds=1,
                                latency={"GET": dict(successful=500, p50_ms=1, p95_ms=2, p99_ms=3)}))
        result = summarize(samples, settings)["get"]
        self.assertIn("cpu_us_per_op", result["anvil_vs_warp"])
        self.assertNotIn("GET.p99_ms", result["anvil_vs_warp"])
        self.assertIn("GET.p99_ms", result["unpaired_metrics"])
        samples[0]["elapsed_s"] = 6
        self.assertEqual(summarize(samples, settings)["get"]["incompatible"], ["delivered rate"])

    def test_incomplete_or_duplicate_pair(self):
        for rows in (self.samples[:1], self.samples * 2):
            with self.assertRaises(ValueError):
                summarize(rows, self.settings)

    def test_raw_capture_revalidation(self):
        self.settings["multipart"]["warp"].pop("size")
        with self.assertRaisesRegex(ValueError, "geometry"):
            summarize(self.samples, self.settings)
        self.settings["multipart"]["warp"]["size"] = 64
        for key in ("bytes", "successful", "transferred_bytes", "elapsed_s"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                summarize([dict(self.samples[0], **{key: 0}), self.samples[1]], self.settings)
        self.samples[1]["latency"]["MULTIPART-PUT"]["p99_ms"] = 0
        with self.assertRaisesRegex(ValueError, "latency"):
            summarize(self.samples, self.settings)

    def test_resource_window_excludes_setup_and_export(self):
        row = self.samples[1]
        row.update(process_start_us=0, process_end_us=7_000_000, phase_start_us=1_000_000,
                   resource_samples=[(500_000, 0.1, 8192), (1_100_000, 0.5, 4000),
                                     (5_900_000, 1.5, 3000), (6_100_000, 2.0, 8000)])
        row["phase_resources"] = phase_resources(row)
        self.assertEqual(row["phase_resources"], dict(observed_s=4.8, cpu_seconds=1, sampled_peak_rss_kib=4000))
        summarize(self.samples, self.settings)
        row["phase_resources"]["cpu_seconds"] = 2
        with self.assertRaisesRegex(ValueError, "raw samples"):
            summarize(self.samples, self.settings)
        row["resource_samples"] = []
        self.assertIsNone(phase_resources(row))
        row["phase_start_us"] = 3_000_000
        with self.assertRaisesRegex(ValueError, "lifetime"):
            phase_resources(row)

    @unittest.skipUnless(sys.platform == "linux", "Linux process accounting")
    def test_client_lifetime_and_exit_status(self):
        with tempfile.TemporaryDirectory() as work:
            ballast = bytearray(256 << 20)
            output, usage = run_client([sys.executable, "-c", "import time; time.sleep(.2); print(123)"],
                                       Path(work), None)
            self.assertEqual(output.strip(), "123")
            self.assertGreater(usage["peak_rss_kib"], 0)
            self.assertLess(usage["peak_rss_kib"] * 1024, len(ballast), "peak includes the harness")
            self.assertGreater(usage["process_end_us"], usage["process_start_us"])
            self.assertGreater(usage["process_cpu_seconds"], 0)
            with self.assertRaises(subprocess.CalledProcessError):
                run_client([sys.executable, "-c", "raise SystemExit(4)"], Path(work), None)

    def test_bad_accounting(self):
        for key in ("started", "successful", "scheduled", "failed", "cancelled", "missed",
                    "unaccounted", "first_error", "interrupted", "bytes", "retried"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                anvil_sample(dict(self.data, **{key: 1}), 64)


if __name__ == "__main__":
    unittest.main()
