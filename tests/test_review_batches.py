"""多批复核诊断端到端测试：真实运行随仓 Linux ELF，在 48 MiB RLIMIT_AS
上限下复现“前几批出和值、第 5 批左右建不出复核线程”，并验证稳态异步
run 的 round_id 早返回、批次进度、/api/diagnose 并发可用与收尾指标。

运行: python3 -m unittest tests.test_review_batches -v
      python3 -m unittest discover -s tests
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.review import (  # noqa: E402
    BATCH_COUNT,
    DEFAULT_VMEM_LIMIT_MIB,
    ReviewRequestError,
    check_review_report,
    execute_review_case,
)
from service.server import create_server  # noqa: E402

ELF = ROOT / "sample" / "recorder"


def ensure_elf() -> None:
    if not ELF.exists() or not os.access(ELF, os.X_OK):
        subprocess.run(
            ["bash", str(ROOT / "scripts" / "build_sample.sh"), "gcc"],
            check=True, cwd=str(ROOT),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )


def default_expected_sums() -> dict[str, int]:
    # C/服务缺省帧值：第 k 批 [k*10, k*20, 7, 3] -> 30k+10
    return {str(k): 30 * k + 10 for k in range(1, BATCH_COUNT + 1)}


class ReviewElfModeTests(unittest.TestCase):
    def test_elf_help_documents_review_mode(self) -> None:
        ensure_elf()
        out = subprocess.run([str(ELF), "--help"], check=True,
                             capture_output=True, text=True)
        self.assertIn("--review-batches", out.stdout)
        self.assertIn("--lifecycle", out.stdout)


class ReviewContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()

    def test_as_is_trial_matches_prompt_measurements(self) -> None:
        """原样试跑 10ms 采样 / 5ms 复核：首个失败批号 + 三项实测阈值。"""
        report = execute_review_case(
            {"sample_ms": 10, "review_ms": 5},
            elf_path=ELF, default_lifecycle="as_is")
        errors = check_review_report(report)
        self.assertEqual(errors, [], msg="; ".join(errors))

        self.assertEqual(report["status"], "failure_reproduced")
        self.assertEqual(report["lifecycle"], "as_is")
        # 确定性实现下本环境稳定在第 5 批；放宽到合理区间防跨环境抖动
        fb = report["first_failed_batch"]
        self.assertIsInstance(fb, int)
        self.assertIn(fb, range(3, 8))

        # 前几批已出和值，且和值与帧值一致
        self.assertGreaterEqual(len(report["sums"]), 1)
        self.assertEqual(
            [int(b) for b in report["sums"]],
            list(range(1, fb)),
            "成功批次必须是首个失败批号之前的连续前缀")
        for b, s in report["sums"].items():
            row = report["parameters"]["batches"][int(b) - 1]
            self.assertEqual(s, sum(row))

        # 题目给定的失败时刻实测阈值（API 独立 /proc 实测）
        api = report["first_failure"]["api_measured"]
        self.assertLessEqual(api["threads_alive"], 3)
        self.assertLess(api["rss_mib"], 16.0)
        self.assertGreater(api["vsz_mib"], 36.0)
        self.assertLessEqual(api["vsz_kib"],
                             DEFAULT_VMEM_LIMIT_MIB * 1024)
        checks = report["first_failure"]["checks"]
        self.assertTrue(checks["threads_le_3"])
        self.assertTrue(checks["rss_lt_16_mib"])
        self.assertTrue(checks["vsz_gt_36_mib"])
        self.assertTrue(checks["vsz_at_or_below_48_mib_cap"])
        self.assertTrue(checks["api_sample_metrics_consistent"])

        # 48MiB 上限确实通过 RLIMIT_AS 施加到了 ELF
        self.assertEqual(
            report["vmem_limit"]["elf_reported_soft_kib"],
            DEFAULT_VMEM_LIMIT_MIB * 1024)

        # 样例正常退出、无残留进程
        self.assertEqual(report["process"]["exit_code"], 0)
        self.assertEqual(report["process"]["residual_process_count"], 0)
        self.assertFalse(report["process"]["pid_alive_after_close"])
        self.assertEqual(report["warnings"], [])

    def test_steady_trial_all_eight_sums_and_memory_cap(self) -> None:
        """稳态试跑 30/150：8 批和值齐全、采样≤500ms、峰值≤48MiB、退出干净。"""
        report = execute_review_case(
            {"sample_ms": 30, "review_ms": 150, "lifecycle": "steady"},
            elf_path=ELF)
        errors = check_review_report(report)
        self.assertEqual(errors, [], msg="; ".join(errors))

        self.assertEqual(report["status"], "completed_all_sums")
        self.assertIsNone(report["first_failed_batch"])
        self.assertEqual(report["sums"], default_expected_sums())
        self.assertEqual(report["succeeded_batches"], list(range(1, 9)))
        self.assertEqual(report["failed_batches"], [])
        self.assertLessEqual(report["sampling"]["total_ms"], 500.0)
        self.assertTrue(report["sampling"]["within_budget"])
        self.assertLessEqual(report["memory"]["peak_vsz_mib"], 48.0)
        # 修复态实际峰值约 17 MiB（单条复用栈），留断言记录真实量级
        self.assertLess(report["memory"]["peak_vsz_mib"], 30.0)
        self.assertEqual(report["process"]["exit_code"], 0)
        self.assertEqual(report["process"]["residual_process_count"], 0)

    def test_profile_presets(self) -> None:
        as_is = execute_review_case({"profile": "as_is"}, elf_path=ELF)
        self.assertEqual(as_is["parameters"]["sample_ms"], 10)
        self.assertEqual(as_is["parameters"]["review_ms"], 5)
        self.assertEqual(as_is["status"], "failure_reproduced")

        steady = execute_review_case({"profile": "steady"}, elf_path=ELF)
        self.assertEqual(steady["parameters"]["sample_ms"], 30)
        self.assertEqual(steady["parameters"]["review_ms"], 150)
        self.assertEqual(steady["status"], "completed_all_sums")

    def test_custom_frame_values_summed_correctly(self) -> None:
        values = [
            [1, 2, 3, 4], [10, 20, 30, 40], [-5, 5, 0, 100], [7, 7, 7, 7],
            [100, 200, 300, 400], [1, 1, 1, 1], [2, 4, 8, 16],
            [1000, -1000, 5, 7],
        ]
        report = execute_review_case(
            {"batches": values, "sample_ms": 5, "review_ms": 5,
             "lifecycle": "steady"}, elf_path=ELF)
        self.assertEqual(
            report["sums"],
            {str(i + 1): sum(row) for i, row in enumerate(values)})
        self.assertTrue(all(
            c["sum_matches_expected"] for c in report["batches"]
            if c["state"] == "sum_ready"))

    def test_flat_32_values_and_value_string_accepted(self) -> None:
        flat = [v for row in default_batches() for v in row]
        r1 = execute_review_case(
            {"frame_values": flat, "sample_ms": 5, "review_ms": 5,
             "lifecycle": "steady"}, elf_path=ELF)
        self.assertEqual(len(r1["sums"]), 8)

        text = ";".join(",".join(map(str, row)) for row in default_batches())
        r2 = execute_review_case(
            {"values": text, "sample_ms": 5, "review_ms": 5,
             "lifecycle": "steady"}, elf_path=ELF)
        self.assertEqual(r2["sums"], default_expected_sums())

    def test_invalid_parameters_rejected(self) -> None:
        with self.assertRaises(ReviewRequestError):
            execute_review_case({"sample_ms": 0}, elf_path=ELF)
        with self.assertRaises(ReviewRequestError):
            execute_review_case(
                {"batches": [[1, 2, 3]] * 8}, elf_path=ELF)
        with self.assertRaises(ReviewRequestError):
            execute_review_case(
                {"batches": [[1, 2, 3, 4]] * 7}, elf_path=ELF)
        with self.assertRaises(ReviewRequestError):
            execute_review_case({"lifecycle": "bogus"}, elf_path=ELF)


def default_batches() -> list[list[int]]:
    return [[(b + 1) * 10, (b + 1) * 20, 7, 3] for b in range(BATCH_COUNT)]


class ReviewHttpApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()
        cls.httpd = create_server("127.0.0.1", 0, ELF)
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever,
                                     daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.thread.join(timeout=3)

    def _get(self, path: str, timeout: float = 30):
        with urllib.request.urlopen(
                f"http://127.0.0.1:{self.port}{path}", timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def _post(self, path: str, payload: dict, timeout: float = 60):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_sync_alias_as_is_over_http(self) -> None:
        status, report = self._post(
            "/api/review-diagnose", {"sample_ms": 10, "review_ms": 5})
        self.assertEqual(status, 200)
        self.assertEqual(check_review_report(report), [])
        api = report["first_failure"]["api_measured"]
        self.assertLessEqual(api["threads_alive"], 3)
        self.assertLess(api["rss_mib"], 16)
        self.assertGreater(api["vsz_mib"], 36)

        # 别名路由同样可用
        status2, r2 = self._post("/api/review",
                                 {"profile": "as_is"})
        self.assertEqual(status2, 200)
        self.assertEqual(r2["status"], "failure_reproduced")

    def test_async_steady_round_id_and_live_batch_states(self) -> None:
        t0 = time.monotonic()
        status, start = self._post(
            "/api/review-runs", {"sample_ms": 30, "review_ms": 150})
        post_elapsed = time.monotonic() - t0
        self.assertEqual(status, 200)
        rid = start["round_id"]
        self.assertTrue(rid.startswith("rv-"))
        # “8 批采完先返回 round_id”：POST 不应等待 150ms×8 复核
        self.assertLess(post_elapsed, 3.0)
        self.assertLessEqual(start["sampling"]["total_ms"], 500.0)

        saw_reviewing = False
        saw_mix = False
        final = None
        deadline = time.time() + 15
        while time.time() < deadline:
            _st, rec = self._get(f"/api/runs/{rid}")
            if rec.get("kind") == "review_batches_report":
                final = rec
                break
            reviewing = rec.get("reviewing_batches", [])
            ready = rec.get("sum_ready_batches", [])
            if reviewing:
                saw_reviewing = True
            if reviewing and ready:
                saw_mix = True
            time.sleep(0.05)

        self.assertIsNotNone(final, "异步复核 run 未在超时内完成")
        # 慢复核在途时确实观察到“复核中”，且曾与“已出和值”同时存在
        self.assertTrue(saw_reviewing, "轮询未观察到 reviewing 批次")
        self.assertTrue(saw_mix, "未观察到已出和值与复核中批次并存")

        self.assertEqual(check_review_report(final), [])
        self.assertEqual(final["status"], "completed_all_sums")
        self.assertEqual(final["sums"], default_expected_sums())
        self.assertLessEqual(final["sampling"]["total_ms"], 500.0)
        self.assertLessEqual(final["memory"]["peak_vsz_mib"], 48.0)
        self.assertEqual(final["process"]["exit_code"], 0)
        self.assertEqual(final["process"]["residual_process_count"], 0)

        # /api/runs 列表包含该 round_id
        _st, listing = self._get("/api/runs")
        self.assertIn(rid, [r.get("round_id") for r in listing["runs"]])

    def test_diagnose_still_runs_immediately_during_slow_review(self) -> None:
        _st, start = self._post(
            "/api/review-runs", {"sample_ms": 30, "review_ms": 150})
        rid = start["round_id"]
        time.sleep(0.1)  # 让慢复核进入在途状态

        t0 = time.monotonic()
        status, diag = self._post("/api/diagnose", {"mode": "main_only"},
                                  timeout=30)
        elapsed = time.monotonic() - t0
        self.assertEqual(status, 200)
        self.assertEqual(diag["status"], "confirmed")
        self.assertEqual(diag["cross_check"]["exit_code"], 0)
        # 旧换核诊断不应被后台慢复核阻塞
        self.assertLess(elapsed, 10.0)

        # 收尾异步 run
        deadline = time.time() + 15
        while time.time() < deadline:
            _st, rec = self._get(f"/api/runs/{rid}")
            if rec.get("kind") == "review_batches_report":
                self.assertEqual(rec["status"], "completed_all_sums")
                break
            time.sleep(0.1)
        else:  # pragma: no cover
            self.fail("慢复核 run 未完成")

    def test_diagnose_scenario_dispatch_and_400(self) -> None:
        status, report = self._post(
            "/api/diagnose",
            {"scenario": "review_batches", "sample_ms": 10, "review_ms": 5})
        self.assertEqual(status, 200)
        self.assertEqual(report["feature"], "multi_batch_review")
        self.assertEqual(report["first_failed_batch"], 5)

        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/review-diagnose",
            data=json.dumps({"sample_ms": -1}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(req, timeout=10)
        self.assertEqual(cm.exception.code, 400)

    def test_unknown_review_run_is_404(self) -> None:
        with self.assertRaises(urllib.error.HTTPError) as cm:
            self._get("/api/runs/rv-does-not-exist")
        self.assertEqual(cm.exception.code, 404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
