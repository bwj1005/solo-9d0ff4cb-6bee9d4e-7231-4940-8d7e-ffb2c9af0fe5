#!/usr/bin/env python3
"""多批复核诊断 API 的一键实跑校验（对已启动的服务发真实 HTTP 请求）。

按题目两条标准 trial 逐条核对：
  1. 原样试跑 POST /api/review-diagnose {"sample_ms":10,"review_ms":5}：
     前几批出和值；返回首个失败批号；失败当时实测
     存活线程 ≤3、驻留内存 <16 MiB、虚拟内存 >36 MiB（且 ≤48 MiB 上限）；
     ELF 退出码 0、无残留进程。
  2. 稳态试跑 POST /api/review-runs {"sample_ms":30,"review_ms":150}：
     8 批采完即返回 round_id，采样总耗时 ≤500ms；慢复核在途时
     GET /api/runs/<round_id> 能同时看到“已出和值”与“复核中”批次；
     在途期间 POST /api/diagnose 仍立即成功；收尾后 8 批和值齐全、
     虚拟内存峰值 ≤48 MiB、样例正常退出无残留。

用法:
  python3 scripts/verify_review_api.py [--base-url http://127.0.0.1:18080]
退出码 0 = 全部断言通过。
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.review import check_review_report  # noqa: E402


class Checker:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")
        self.failures: list[str] = []

    def check(self, cond: bool, label: str, detail: str = "") -> None:
        mark = "PASS" if cond else "FAIL"
        print(f"  [{mark}] {label}" + (f" — {detail}" if detail else ""))
        if not cond:
            self.failures.append(f"{label} {detail}")

    def request(self, method: str, path: str, payload=None, timeout=60):
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers, method=method)
        t0 = time.monotonic()
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            return resp.status, body, (time.monotonic() - t0) * 1000.0

    def wait_health(self, timeout_s: float = 10.0) -> None:
        deadline = time.time() + timeout_s
        last = ""
        while time.time() < deadline:
            try:
                st, h, _ = self.request("GET", "/api/health", timeout=5)
                if st == 200 and h.get("status") == "ok":
                    return
                last = f"status={st}"
            except Exception as exc:  # noqa: BLE001
                last = repr(exc)
            time.sleep(0.2)
        raise RuntimeError(f"服务健康检查失败: {last}")

    def verify_as_is(self) -> None:
        print("\n=== [trial 1] 原样试跑 10ms 采样 / 5ms 复核"
              " -> POST /api/review-diagnose ===")
        st, r, ms = self.request(
            "POST", "/api/review-diagnose",
            {"sample_ms": 10, "review_ms": 5})
        self.check(st == 200, "HTTP 200", f"{st} {ms:.0f}ms")
        self.check(r.get("feature") == "multi_batch_review",
                   "响应标识为 multi_batch_review")
        self.check(check_review_report(r) == [],
                   "报告通过 check_review_report 契约校验",
                   "; ".join(check_review_report(r)))
        fb = r.get("first_failed_batch")
        self.check(isinstance(fb, int) and 1 <= fb <= 8,
                   "返回首个失败批号", f"first_failed_batch={fb}")
        sums = r.get("sums") or {}
        self.check(len(sums) >= 1, "前几批已出和值", f"sums={sums}")
        # 和值正确性
        ok_sum = all(
            int(s) == sum(r["parameters"]["batches"][int(b) - 1])
            for b, s in sums.items())
        self.check(ok_sum, "已出和值与 4 个帧值求和一致")

        fs = r.get("first_failure") or {}
        api = fs.get("api_measured") or {}
        th = api.get("threads_alive")
        rss = api.get("rss_mib")
        vsz = api.get("vsz_mib")
        self.check(isinstance(th, int) and th <= 3,
                   "失败当时存活线程 ≤ 3", f"threads_alive={th}")
        self.check(isinstance(rss, (int, float)) and rss < 16,
                   "失败当时驻留内存 < 16 MiB", f"rss={rss} MiB")
        self.check(isinstance(vsz, (int, float)) and vsz > 36,
                   "失败当时虚拟内存 > 36 MiB", f"vsz={vsz} MiB")
        self.check(isinstance(vsz, (int, float)) and vsz <= 48,
                   "失败当时虚拟内存未超 48 MiB 上限", f"vsz={vsz} MiB")
        self.check((fs.get("checks") or {}).get(
            "api_sample_metrics_consistent") is True,
            "API /proc 实测与 ELF 自报快照一致")

        proc = r.get("process") or {}
        self.check(proc.get("exit_code") == 0, "样例退出码 0",
                   f"exit_code={proc.get('exit_code')}")
        self.check(proc.get("residual_process_count") == 0,
                   "无残留进程",
                   f"residual={proc.get('residual_process_count')}")
        print(f"  摘要: first_failed_batch={fb} sums={sums} "
              f"threads={th} rss={rss}MiB vsz={vsz}MiB "
              f"peak_vsz={ (r.get('memory') or {}).get('peak_vsz_mib') }MiB")

    def verify_steady(self) -> None:
        print("\n=== [trial 2] 稳态试跑 30ms 采样 / 150ms 复核"
              " -> POST /api/review-runs ===")
        st, start, post_ms = self.request(
            "POST", "/api/review-runs",
            {"sample_ms": 30, "review_ms": 150})
        self.check(st == 200, "HTTP 200", f"{st} POST 耗时 {post_ms:.0f}ms")
        rid = start.get("round_id")
        self.check(isinstance(rid, str) and rid.startswith("rv-"),
                   "8 批采完先返回 round_id", f"round_id={rid}")
        sampling = start.get("sampling") or {}
        total = sampling.get("total_ms")
        self.check(isinstance(total, (int, float)) and total <= 500,
                   "采样总耗时 ≤ 500ms", f"sampling.total_ms={total}")
        self.check(start.get("status") in ("sampling_complete", "reviewing"),
                   "返回时处于采完/复核在途阶段", f"status={start.get('status')}")

        # 慢复核在途期间，/api/diagnose 仍可立即执行
        diag: dict = {}
        diag_err: list[str] = []

        def hit_diagnose() -> None:
            t0 = time.monotonic()
            try:
                s, d, _ms = self.request(
                    "POST", "/api/diagnose", {"mode": "main_only"}, timeout=30)
                diag["status"] = s
                diag["elapsed_ms"] = (time.monotonic() - t0) * 1000
                diag["confirmed"] = d.get("status") == "confirmed"
                diag["exit0"] = (d.get("cross_check") or {}).get(
                    "exit_code") == 0
            except Exception as exc:  # noqa: BLE001
                diag_err.append(repr(exc))

        th = threading.Thread(target=hit_diagnose, daemon=True)
        th.start()

        saw_reviewing = False
        saw_mix = False
        final = None
        trace: list[str] = []
        deadline = time.time() + 20
        while time.time() < deadline:
            _st, rec, _ms = self.request("GET", f"/api/runs/{rid}")
            if rec.get("kind") == "review_batches_report":
                final = rec
                break
            reviewing = rec.get("reviewing_batches", [])
            ready = rec.get("sum_ready_batches", [])
            if reviewing:
                saw_reviewing = True
            if reviewing and ready:
                saw_mix = True
            trace.append(f"{rec.get('status')}:"
                         f"reviewing={reviewing},ready={len(ready)}")
            time.sleep(0.05)

        th.join(timeout=30)
        self.check(not diag_err and diag.get("status") == 200
                   and diag.get("confirmed") and diag.get("exit0"),
                   "慢复核在途时 POST /api/diagnose 仍成功执行",
                   f"diag={diag} err={diag_err}")
        self.check(diag.get("elapsed_ms", 99999) < 10000,
                   "/api/diagnose 未被后台慢复核阻塞",
                   f"elapsed={diag.get('elapsed_ms'):.0f}ms"
                   if diag.get("elapsed_ms") else "")

        self.check(final is not None, "收尾后可经 /api/runs/<id> 查到完整报告",
                    "poll trace: " + " | ".join(trace[:6]) + " ...")
        if final is None:
            return
        self.check(check_review_report(final) == [],
                   "稳态报告通过契约校验",
                   "; ".join(check_review_report(final)))
        self.check(final.get("status") == "completed_all_sums",
                   "8 批全部完成", f"status={final.get('status')}")
        sums = final.get("sums") or {}
        self.check(len(sums) == 8, "8 批和值齐全", f"sums={sums}")
        ok_sum = all(
            int(s) == sum(final["parameters"]["batches"][int(b) - 1])
            for b, s in sums.items())
        self.check(ok_sum, "8 个和值均与帧值求和一致")
        peak = (final.get("memory") or {}).get("peak_vsz_mib")
        self.check(isinstance(peak, (int, float)) and peak <= 48,
                   "虚拟内存峰值 ≤ 48 MiB", f"peak_vsz={peak} MiB")
        samp_total = (final.get("sampling") or {}).get("total_ms")
        self.check(isinstance(samp_total, (int, float)) and samp_total <= 500,
                   "收尾报告采样总耗时 ≤ 500ms", f"total={samp_total}ms")
        proc = final.get("process") or {}
        self.check(proc.get("exit_code") == 0, "样例正常退出",
                   f"exit_code={proc.get('exit_code')}")
        self.check(proc.get("residual_process_count") == 0,
                   "无残留进程",
                   f"residual={proc.get('residual_process_count')}")
        self.check(saw_reviewing, "轮询观察到“复核中”批次")
        self.check(saw_mix, "轮询观察到“已出和值 + 复核中”并存")

        _st, listing, _ms = self.request("GET", "/api/runs")
        self.check(rid in [r.get("round_id") for r in listing.get("runs", [])],
                   "round_id 出现在 GET /api/runs 列表")
        print(f"  摘要: rid={rid} sums={len(sums)}/8 "
              f"sampling={samp_total}ms peak_vsz={peak}MiB "
              f"diag={diag.get('elapsed_ms', 0):.0f}ms")

    def run(self) -> int:
        print(f"[verify-review-api] base={self.base}")
        self.wait_health()
        self.verify_as_is()
        self.verify_steady()
        if self.failures:
            print("\n=== REVIEW API VERIFICATION FAILED ===")
            for f in self.failures:
                print(f"  - {f}")
            return 1
        print("\n=== REVIEW API VERIFICATION PASSED ===")
        return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url",
                        default="http://127.0.0.1:8080")
    args = parser.parse_args(argv)
    return Checker(args.base_url).run()


if __name__ == "__main__":
    raise SystemExit(main())
