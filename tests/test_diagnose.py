"""端到端测试：真实编译并运行随服务交付的 Linux ELF 样例，校验换核诊断契约。

运行: python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.cli import check_report  # noqa: E402
from service.orchestrator import (  # noqa: E402
    available_cpus,
    choose_pair,
    run_diagnosis,
    run_round,
)
from service.server import create_server  # noqa: E402

ELF = ROOT / "sample" / "recorder"


def ensure_elf() -> None:
    if not ELF.exists() or not os.access(ELF, os.X_OK):
        subprocess.run(
            ["bash", str(ROOT / "scripts" / "build_sample.sh"), "gcc"],
            check=True,
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )


class ElfArtifactTests(unittest.TestCase):
    def test_delivered_elf_is_real_static_linux_x86_64(self) -> None:
        ensure_elf()
        data = ELF.read_bytes()
        self.assertEqual(data[:4], b"\x7fELF", "缺少 ELF magic")
        self.assertEqual(data[4], 2, "应为 ELF64")
        self.assertEqual(int.from_bytes(data[18:20], "little"), 62, "应为 x86-64")
        # PT_INTERP 不存在 => 静态链接
        e_phoff = int.from_bytes(data[32:40], "little")
        e_phentsize = int.from_bytes(data[54:56], "little")
        e_phnum = int.from_bytes(data[56:58], "little")
        interp = False
        for i in range(e_phnum):
            off = e_phoff + i * e_phentsize
            if int.from_bytes(data[off:off + 4], "little") == 3:
                interp = True
        self.assertFalse(interp, "交付的样例应为静态链接 ELF")

    def test_elf_help(self) -> None:
        ensure_elf()
        out = subprocess.run(
            [str(ELF), "--help"], check=True, capture_output=True, text=True
        )
        self.assertIn("--old-cpu", out.stdout)


class CoreSelectionTests(unittest.TestCase):
    def test_choose_pair_random_distinct(self) -> None:
        old, new, how = choose_pair([0, 1, 2, 3])
        self.assertNotEqual(old, new)
        self.assertIn(old, [0, 1, 2, 3])
        self.assertIn(new, [0, 1, 2, 3])
        self.assertEqual(how, "random")

    def test_choose_pair_requested(self) -> None:
        self.assertEqual(choose_pair([0, 1, 2], old_cpu=2, new_cpu=0),
                         (2, 0, "requested"))
        with self.assertRaises(ValueError):
            choose_pair([0, 1], old_cpu=0, new_cpu=0)
        with self.assertRaises(ValueError):
            choose_pair([0, 1], old_cpu=9)
        with self.assertRaises(ValueError):
            choose_pair([0])


@unittest.skipUnless(len(available_cpus()) >= 2, "环境可用逻辑核少于 2")
class RoundContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()

    def _assert_round(self, report: dict, mode: str, expect_review_core: int,
                      expect_sampler_after: list[int]) -> None:
        errors = check_report(report)
        self.assertEqual(errors, [], msg="; ".join(errors))

        cores = report["cores"]
        old, new = cores["old_cpu"], cores["new_cpu"]
        self.assertIn(old, cores["available"])
        self.assertIn(new, cores["available"])
        self.assertNotEqual(old, new)

        t = report["threads"]
        # 换核前后实测允许核
        self.assertEqual(t["main"]["affinity_before"], [old])
        self.assertEqual(t["main"]["affinity_after"], [new])
        self.assertEqual(t["sampler"]["affinity_before"], [old])
        self.assertEqual(t["sampler"]["affinity_after"], expect_sampler_after)
        # 复核线程新建时实测
        self.assertEqual(t["review"]["affinity_at_create"], [expect_review_core])
        self.assertEqual(t["review"]["affinity_self_reported"],
                         [expect_review_core])
        self.assertTrue(t["review"]["created_after_confirmation"])
        # 三条线程收尾状态
        self.assertEqual(t["main"]["affinity_final"], [new])
        self.assertEqual(t["sampler"]["affinity_final"], expect_sampler_after)
        self.assertEqual(t["review"]["affinity_final"], [expect_review_core])

        # 帧契约
        self.assertEqual(report["frames"]["completed"], [1, 2, 3, 4, 5, 6, 7, 8])
        self.assertTrue(report["frames"]["in_order"])
        self.assertTrue(report["frames"]["each_once"])
        f4 = report["frames"]["frame4"]
        self.assertAlmostEqual(f4["measured_duration_ms"], 200, delta=60)
        self.assertFalse(f4["completed_at_confirmation"],
                         "确认应发生在第4帧约200ms处理的早期")
        self.assertGreater(f4["done_minus_confirm_ns"], 50_000_000)  # >50ms

        # 耗时与确认
        m = report["migration"]
        self.assertTrue(m["confirmed"])
        self.assertGreater(m["elapsed_init_to_confirm_ms"], 0)
        self.assertLess(m["elapsed_init_to_confirm_ms"], 2000)
        self.assertTrue(m["requested_during_frame4"])
        self.assertGreater(m["migrate_offset_into_frame4_ms"], 0)
        self.assertLess(m["migrate_offset_into_frame4_ms"], 100)
        self.assertGreater(m["elapsed_confirm_to_review_created_ms"], 0)

        # 判定与交叉核对
        v = report["verdict"]
        if mode == "main_only":
            self.assertFalse(v["old_core_can_be_freed"])
            self.assertEqual(set(v["threads_still_on_old"]), {"sampler", "review"})
        else:
            self.assertTrue(v["old_core_can_be_freed"])
            self.assertEqual(v["threads_still_on_old"], [])
            self.assertEqual(set(v["threads_on_new"]), {"main", "sampler", "review"})
        self.assertTrue(report["cross_check"]["api_vs_sample_affinity_match"])
        self.assertEqual(report["cross_check"]["exit_code"], 0)
        self.assertEqual(report["warnings"], [])

    def test_main_only_round(self) -> None:
        report = run_round("main_only", elf_path=ELF, frame4_ms=200,
                           migrate_offset_ms=25)
        self._assert_round(report, "main_only",
                           expect_review_core=report["cores"]["old_cpu"],
                           expect_sampler_after=[report["cores"]["old_cpu"]])

    def test_group_round(self) -> None:
        report = run_round("group", elf_path=ELF, frame4_ms=200,
                          migrate_offset_ms=25)
        self._assert_round(report, "group",
                           expect_review_core=report["cores"]["new_cpu"],
                           expect_sampler_after=[report["cores"]["new_cpu"]])

    def test_explicit_cores_respected(self) -> None:
        avail = available_cpus()
        old, new = avail[0], avail[1]
        report = run_round("group", old_cpu=old, new_cpu=new, elf_path=ELF)
        self.assertEqual(report["cores"]["old_cpu"], old)
        self.assertEqual(report["cores"]["new_cpu"], new)
        self.assertEqual(report["cores"]["selection"], "requested")

    def test_both_aggregate(self) -> None:
        result = run_diagnosis(mode="both", elf_path=ELF)
        self.assertTrue(result["runnable"])
        self.assertEqual(len(result["rounds"]), 2)
        self.assertEqual(set(result["by_mode"]), {"main_only", "group"})
        errors: list[str] = []
        for r in result["rounds"]:
            errors.extend(check_report(r))
        self.assertEqual(errors, [])

    def test_single_cpu_affinity_means_not_runnable(self) -> None:
        """把测试进程自身亲和性收缩到一个核，API 必须报告无法试跑。"""
        original = set(available_cpus())
        only = sorted(original)[0]
        try:
            os.sched_setaffinity(0, {only})
            self.assertEqual(available_cpus(), [only])
            result = run_diagnosis(mode="both", elf_path=ELF)
            self.assertFalse(result["runnable"])
            self.assertEqual(result["status"], "not_runnable")
            self.assertEqual(result["available_cpus"], [only])
            self.assertIn("无法试跑", result["message_zh"])
        finally:
            os.sched_setaffinity(0, original)
        self.assertEqual(set(available_cpus()), original)


class HttpApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_elf()
        cls.httpd = create_server("127.0.0.1", 0, ELF)
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.thread.join(timeout=3)

    def _get(self, path: str):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}",
                                    timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def _post(self, path: str, payload: dict):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_health_and_cores(self) -> None:
        status, health = self._get("/api/health")
        self.assertEqual(status, 200)
        self.assertEqual(health["status"], "ok")
        self.assertTrue(health["elf_sample"]["exists"])
        self.assertEqual(health["elf_sample"]["elf_machine"], "x86-64")
        status, cores = self._get("/api/cores")
        self.assertEqual(status, 200)
        self.assertGreaterEqual(cores["available_count"], 2)
        self.assertTrue(cores["runnable"])

    def test_dashboard_served(self) -> None:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.port}/", timeout=10
        ) as resp:
            html = resp.read().decode("utf-8")
        self.assertEqual(resp.status, 200)
        self.assertIn("录波台", html)

    def test_post_main_only_over_http(self) -> None:
        status, report = self._post("/api/diagnose", {"mode": "main_only"})
        self.assertEqual(status, 200)
        errors = check_report(report)
        self.assertEqual(errors, [], msg="; ".join(errors))

    def test_post_group_over_http_alias(self) -> None:
        status, report = self._post("/api/diagnose/run", {"mode": "group"})
        self.assertEqual(status, 200)
        self.assertEqual(report["mode"], "group")
        self.assertEqual(report["threads"]["review"]["affinity_at_create"],
                         [report["cores"]["new_cpu"]])

    def test_run_report_by_id(self) -> None:
        _status, report = self._post("/api/diagnose", {"mode": "main_only"})
        rid = report["round_id"]
        status, fetched = self._get(f"/api/runs/{rid}")
        self.assertEqual(status, 200)
        self.assertEqual(fetched["round_id"], rid)
        self.assertIn("threads", fetched)
        self.assertEqual(
            fetched["threads"]["main"]["affinity_after"],
            [fetched["cores"]["new_cpu"]],
        )
        # 不存在的 id 返回 404
        import urllib.error as _ue
        with self.assertRaises(_ue.HTTPError) as cm:
            urllib.request.urlopen(
                f"http://127.0.0.1:{self.port}/api/runs/r-does-not-exist",
                timeout=10,
            )
        self.assertEqual(cm.exception.code, 404)

    def test_bad_mode_400(self) -> None:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/diagnose",
            data=json.dumps({"mode": "bogus"}).encode(),
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(req, timeout=10)
        self.assertEqual(cm.exception.code, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
