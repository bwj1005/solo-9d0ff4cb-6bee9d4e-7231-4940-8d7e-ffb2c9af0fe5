"""诊断 API（Python 标准库实现，无第三方依赖）。

路由:
  GET  /                       中文诊断控制台（单文件页面）
  GET  /api                    API 目录
  GET  /api/health             健康检查 + ELF 交付物信息
  GET  /api/cores              服务实测可用逻辑核与是否够两轮选核
  GET  /api/preflight          启动试跑前检查（核数 + ELF）
  POST /api/diagnose           换核诊断；body/query:
                                 mode=main_only|group|both(默认 both)
                                 old_cpu=<int> new_cpu=<int>
                                 frame4_ms=<int> frame_ms=<int>
                                 migrate_offset_ms=<float>
                               也可用 scenario=review_batches 转入多批复核
  POST /api/diagnose/run       同上（语义别名，mode 默认 both）
  GET  /api/runs               最近诊断记录摘要（含多批复核 run）
  GET  /api/runs/<round_id>    某次完整报告 / 多批复核 run 实时进度

  多批复核诊断（48 MiB 虚拟内存上限下实跑 ELF review-batches 场景）:
  POST /api/review-diagnose    同步跑完整轮并返回报告（默认 as_is 原样复现；
                                 传 lifecycle=steady/profile=steady 跑修复态）
  别名: /api/review-diagnose/run /api/review /api/reviews /api/batch-review
        /api/batch-reviews /api/review-batches /api/review/batches
        /api/diagnose/review /api/diagnose/review-batches
        /api/diagnose/batch-review（GET 同路径支持 query 触发）
  POST /api/review-runs        异步稳态 run：8 批采完即返回 round_id，
                                 后台继续慢复核；GET /api/runs/<id> 轮询。
  别名: /api/review/runs /api/review/start /api/review/run
        /api/batch-runs /api/batch-review-runs /api/review-batch-runs
        /api/diagnose/review-runs；POST /api/runs 同样创建异步复核 run。

仅使用标准库，便于在 python:3.12-slim 中直接运行，也便于 Docker Compose 交付。
"""

from __future__ import annotations

import json
import os
import threading
import time
import traceback
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from . import __version__
from . import review as review_svc
from .orchestrator import (
    DEFAULT_ELF,
    MODES,
    available_cpus,
    inspect_elf,
    run_diagnosis,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
WEB_INDEX = REPO_ROOT / "web" / "index.html"

RUN_LOCK = threading.Lock()          # 换核诊断轮次串行执行（不影响复核后台 run）
HIST_LOCK = threading.Lock()
HISTORY: deque[dict[str, Any]] = deque(maxlen=32)

MAX_BODY_BYTES = 64 * 1024

# 多批复核：同步完整报告路由（GET/POST 均可）
REVIEW_SYNC_PATHS = frozenset({
    "/api/review-diagnose",
    "/api/review-diagnose/run",
    "/api/review",
    "/api/reviews",
    "/api/batch-review",
    "/api/batch-reviews",
    "/api/review-batches",
    "/api/review/batches",
    "/api/diagnose/review",
    "/api/diagnose/review-batches",
    "/api/diagnose/batch-review",
})
# 多批复核：异步 run（采完 8 批即返回 round_id）
REVIEW_ASYNC_PATHS = frozenset({
    "/api/review-runs",
    "/api/review/runs",
    "/api/review/start",
    "/api/review/run",
    "/api/review-batches/run",
    "/api/batch-review/run",
    "/api/batch-runs",
    "/api/batch-review-runs",
    "/api/review-batch-runs",
    "/api/diagnose/review-runs",
})
# 复核 run 记录查询的额外前缀别名（规范路径是 /api/runs/<round_id>）
REVIEW_RECORD_PREFIXES = (
    "/api/review-runs/",
    "/api/review/runs/",
    "/api/review-batch-runs/",
)
REVIEW_SCENARIO_VALUES = frozenset({
    "review", "review_batches", "review-batches", "reviewbatches",
    "batch_review", "batch-review", "batchreview",
    "multi_batch_review", "multi-batch-review", "multibatchreview",
    "review_batches_api",
})
REVIEW_MARKER_KEYS = frozenset({
    "sample_ms", "sample_duration_ms", "review_ms", "review_duration_ms",
    "batches", "batch_values", "frame_values", "review_batches",
})


def _history_summary(report: dict[str, Any]) -> dict[str, Any]:
    if report.get("mode") == "both":
        return {
            "kind": "aggregate",
            "created_at": report.get("created_at"),
            "mode": "both",
            "runnable": report.get("runnable"),
            "status": report.get("status"),
            "round_ids": [r.get("round_id") for r in report.get("rounds", [])],
            "summary": report.get("summary"),
        }
    return {
        "kind": "round",
        "round_id": report.get("round_id"),
        "created_at": report.get("created_at"),
        "mode": report.get("mode"),
        "runnable": report.get("runnable"),
        "status": report.get("status"),
        "old_cpu": report.get("cores", {}).get("old_cpu"),
        "new_cpu": report.get("cores", {}).get("new_cpu"),
        "elapsed_init_to_confirm_ms": report.get("migration", {}).get(
            "elapsed_init_to_confirm_ms"
        ),
        "frame4_completed_at_confirmation": report.get("frames", {})
        .get("frame4", {})
        .get("completed_at_confirmation"),
        "old_core_can_be_freed": report.get("verdict", {}).get(
            "old_core_can_be_freed"
        ),
    }


class DiagnosticHandler(BaseHTTPRequestHandler):
    server_version = f"RecorderDiagnostic/{__version__}"
    elf_path: Path = DEFAULT_ELF

    # 静默默认访问日志，改用带时间戳的一行日志（docker logs 可见）
    def log_message(self, fmt: str, *args: Any) -> None:
        print(
            f"[{time.strftime('%Y-%m-%dT%H:%M:%S')}] {self.address_string()} "
            f"{fmt % args}",
            flush=True,
        )

    # ---------------- 响应工具 ----------------

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(
            obj, ensure_ascii=False, indent=2, allow_nan=False
        ).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: bytes, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(html)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(html)

    def _send_text(self, text: str, status: int = 404) -> None:
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---------------- 参数解析 ----------------

    def _read_params(self) -> dict[str, str]:
        parsed = urlparse(self.path)
        params: dict[str, str] = {}
        for k, v in parse_qs(parsed.query, keep_blank_values=True).items():
            params[k] = v[0]

        length = int(self.headers.get("Content-Length") or 0)
        if length > 0:
            if length > MAX_BODY_BYTES:
                raise ValueError("请求体过大")
            raw = self.rfile.read(length)
            ctype = (self.headers.get("Content-Type") or "").lower()
            if "application/json" in ctype:
                try:
                    data = json.loads(raw.decode("utf-8") or "{}")
                except json.JSONDecodeError as exc:
                    raise ValueError(f"JSON 请求体解析失败: {exc}") from exc
                if not isinstance(data, dict):
                    raise ValueError("JSON 请求体必须是对象")
                for k, v in data.items():
                    if v is None:
                        continue
                    if isinstance(v, bool):
                        params[str(k)] = "true" if v else "false"
                    else:
                        params[str(k)] = str(v)
            elif "application/x-www-form-urlencoded" in ctype or raw:
                form = parse_qs(raw.decode("utf-8", errors="replace"),
                                keep_blank_values=True)
                for k, v in form.items():
                    params[k] = v[0]
        return params

    def _read_request_payload(self) -> dict[str, Any]:
        """读取 query + JSON body，保留 JSON 原生类型（数组/数字/布尔）。

        query 参数一律是字符串；JSON body 的同名字段覆盖 query。
        """
        parsed = urlparse(self.path)
        payload: dict[str, Any] = {}
        for k, v in parse_qs(parsed.query, keep_blank_values=True).items():
            payload[k] = v[0]

        length = int(self.headers.get("Content-Length") or 0)
        if length > 0:
            if length > MAX_BODY_BYTES:
                raise ValueError("请求体过大")
            raw = self.rfile.read(length)
            ctype = (self.headers.get("Content-Type") or "").lower()
            if "application/json" in ctype or raw[:1] in (b"{", b"["):
                try:
                    data = json.loads(raw.decode("utf-8") or "{}")
                except json.JSONDecodeError as exc:
                    raise ValueError(f"JSON 请求体解析失败: {exc}") from exc
                if not isinstance(data, dict):
                    raise ValueError("JSON 请求体必须是对象")
                payload.update(data)
            elif "application/x-www-form-urlencoded" in ctype:
                form = parse_qs(raw.decode("utf-8", errors="replace"),
                                 keep_blank_values=True)
                for k, v in form.items():
                    payload[k] = v[0]
        return payload

    @staticmethod
    def _is_review_request(params: dict[str, Any]) -> bool:
        scenario = str(
            params.get("scenario") or params.get("kind")
            or params.get("feature") or params.get("task") or ""
        ).strip().lower()
        if scenario in REVIEW_SCENARIO_VALUES:
            return True
        return any(k in params and params[k] not in (None, "")
                   for k in REVIEW_MARKER_KEYS)

    @staticmethod
    def _as_int(params: dict[str, str], key: str) -> Optional[int]:
        if key not in params or params[key].strip() == "":
            return None
        try:
            return int(params[key])
        except ValueError as exc:
            raise ValueError(f"参数 {key} 必须是整数，收到 {params[key]!r}") from exc

    @staticmethod
    def _as_float(params: dict[str, str], key: str) -> Optional[float]:
        if key not in params or params[key].strip() == "":
            return None
        try:
            return float(params[key])
        except ValueError as exc:
            raise ValueError(f"参数 {key} 必须是数字，收到 {params[key]!r}") from exc

    # ---------------- 路由 ----------------

    def do_GET(self) -> None:  # noqa: N802
        try:
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                if WEB_INDEX.exists():
                    self._send_html(WEB_INDEX.read_bytes())
                else:
                    self._send_text("web/index.html 缺失", 500)
                return
            if path == "/favicon.ico":
                self.send_response(204)
                self.end_headers()
                return
            if path == "/api":
                self._send_json(self._catalog())
                return
            if path == "/api/health":
                self._handle_health()
                return
            if path == "/api/cores":
                self._handle_cores()
                return
            if path == "/api/preflight":
                self._handle_preflight()
                return
            if path == "/api/runs":
                with HIST_LOCK:
                    runs = list(HISTORY)
                runs.extend(review_svc.list_run_summaries())
                self._send_json(
                    {"runs": runs, "count": len(runs),
                     "review_runs": review_svc.list_run_summaries()})
                return
            if path.startswith("/api/runs/"):
                rid = path.rsplit("/", 1)[-1]
                # 优先返回完整单轮报告缓存（含 both 聚合中的子轮次）
                full = _FULL_REPORTS.get(rid)
                if full is not None:
                    self._send_json(full)
                    return
                # 多批复核 run：最终完整报告或在途实时快照
                review_rec = review_svc.get_record(rid)
                if review_rec is not None:
                    self._send_json(review_rec)
                    return
                with HIST_LOCK:
                    for item in HISTORY:
                        if item.get("round_id") == rid:
                            self._send_json(item)
                            return
                self._send_json({"error": f"未找到诊断记录 {rid}"}, 404)
                return
            for prefix in REVIEW_RECORD_PREFIXES:
                if path.startswith(prefix):
                    rid = path[len(prefix):].strip("/")
                    review_rec = review_svc.get_record(rid)
                    if review_rec is not None:
                        self._send_json(review_rec)
                        return
                    self._send_json(
                        {"error": f"未找到复核记录 {rid}"}, 404)
                    return
            if path in REVIEW_SYNC_PATHS:
                self._handle_review_sync()
                return
            if path in REVIEW_ASYNC_PATHS:
                self._handle_review_async()
                return
            if path == "/api/diagnose":
                # 允许浏览器/curl 直接用 GET 触发（参数走 query）
                self._handle_diagnose()
                return
            self._send_json({"error": "not found", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json(
                {"error": "internal_error", "message": str(exc)}, 500
            )

    def do_POST(self) -> None:  # noqa: N802
        try:
            path = urlparse(self.path).path
            if path in ("/api/diagnose", "/api/diagnose/run"):
                self._handle_diagnose()
                return
            if path in REVIEW_SYNC_PATHS:
                self._handle_review_sync()
                return
            if path in REVIEW_ASYNC_PATHS or path == "/api/runs":
                self._handle_review_async()
                return
            self._send_json({"error": "not found", "path": path}, 404)
        except ValueError as exc:
            self._send_json({"error": "bad_request", "message": str(exc)}, 400)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json(
                {"error": "diagnosis_failed", "message": str(exc),
                 "trace": traceback.format_exc(limit=6)},
                500,
            )

    # ---------------- 业务处理 ----------------

    def _catalog(self) -> dict[str, Any]:
        return {
            "service": "recorder-core-migration-diagnostic",
            "version": __version__,
            "endpoints": [
                {"method": "GET", "path": "/", "desc": "中文诊断控制台页面"},
                {"method": "GET", "path": "/api/health", "desc": "健康检查与 ELF 信息"},
                {"method": "GET", "path": "/api/cores", "desc": "实测可用逻辑核"},
                {"method": "GET", "path": "/api/preflight", "desc": "试跑前检查"},
                {
                    "method": "POST",
                    "path": "/api/diagnose",
                    "desc": "运行换核诊断轮次；scenario=review_batches 时转多批复核",
                    "params": {
                        "mode": "main_only|group|both，默认 both",
                        "old_cpu": "可选，指定旧核",
                        "new_cpu": "可选，指定新核",
                        "frame4_ms": "第4帧时长，默认 200",
                        "frame_ms": "其余帧时长，默认 20",
                        "migrate_offset_ms": "进入第4帧后多久发起迁移，默认 25",
                    },
                },
                {
                    "method": "POST",
                    "path": "/api/review-diagnose",
                    "desc": "多批复核诊断（同步完整报告，48MiB RLIMIT_AS 实跑）",
                    "params": {
                        "batches": "8 批 × 每批 4 个整数，如 [[1,2,3,4],...]；缺省用内置帧值",
                        "sample_ms": "每批采样耗时，原样试跑 10，默认 10",
                        "review_ms": "每批复核耗时，原样试跑 5，默认 5",
                        "lifecycle": "as_is(默认，复现建不出线程)|steady(修复稳态)",
                        "profile": "as_is=10/5 预设；steady=30/150 预设",
                        "vmem_limit_mib": "虚拟内存上限，默认 48",
                    },
                    "aliases": [
                        "/api/review", "/api/reviews", "/api/batch-review",
                        "/api/review-batches", "/api/review/batches",
                        "/api/diagnose/review",
                    ],
                },
                {
                    "method": "POST",
                    "path": "/api/review-runs",
                    "desc": "异步多批复核 run：8 批采完即返回 round_id，"
                            "慢复核在途时用 GET /api/runs/<round_id> 看批次状态",
                    "params": {
                        "sample_ms": "稳态试跑 30（8 批采样总耗时 ≤500ms）",
                        "review_ms": "稳态试跑 150",
                        "lifecycle": "默认 steady（逐批 create+join）",
                        "batches": "8 批 × 4 整数",
                        "vmem_limit_mib": "默认 48",
                    },
                    "aliases": [
                        "/api/review/runs", "/api/review/run",
                        "/api/batch-runs", "/api/review-batch-runs",
                        "POST /api/runs",
                    ],
                },
                {"method": "GET", "path": "/api/runs", "desc": "最近诊断/复核记录"},
                {"method": "GET", "path": "/api/runs/<round_id>",
                 "desc": "完整报告或复核 run 实时批次进度（sum_ready/reviewing/failed）"},
            ],
            "modes": list(MODES),
            "review_spec": {
                "batch_count": 8,
                "integers_per_batch": 4,
                "vmem_limit_mib": 48,
                "as_is_trial": {"sample_ms": 10, "review_ms": 5,
                                "expect": "first_failed_batch≈5; threads≤3; "
                                          "rss<16MiB; vsz>36MiB"},
                "steady_trial": {"sample_ms": 30, "review_ms": 150,
                                 "expect": "sampling≤500ms; 8 sums; "
                                           "peak_vsz≤48MiB; exit 0"},
            },
        }

    def _handle_health(self) -> None:
        info = inspect_elf(self.elf_path).to_dict()
        self._send_json(
            {
                "status": "ok",
                "service": "recorder-core-migration-diagnostic",
                "version": __version__,
                "time_unix_ns": time.time_ns(),
                "elf_sample": info,
            }
        )

    def _handle_cores(self) -> None:
        avail = available_cpus()
        self._send_json(
            {
                "available_cpus": avail,
                "available_count": len(avail),
                "host_logical_cpus": os.cpu_count(),
                "runnable": len(avail) >= 2,
                "requires": 2,
            }
        )

    def _handle_preflight(self) -> None:
        avail = available_cpus()
        info = inspect_elf(self.elf_path).to_dict()
        problems = []
        if len(avail) < 2:
            problems.append(
                f"可用逻辑核仅 {len(avail)} 个，少于 2 个，无法试跑"
            )
        if not info["exists"]:
            problems.append(f"ELF 样例不存在: {self.elf_path}")
        elif not info["executable"]:
            problems.append(f"ELF 样例不可执行: {self.elf_path}")
        if info["elf_class"] != "ELF64" or info["elf_machine"] != "x86-64":
            problems.append(
                f"ELF 架构不符: {info['elf_class']}/{info['elf_machine']}"
            )
        self._send_json(
            {
                "runnable": not problems,
                "available_cpus": avail,
                "available_count": len(avail),
                "elf_sample": info,
                "problems": problems,
                "message_zh": (
                    "预检通过，可以试跑" if not problems
                    else "；".join(problems)
                ),
            }
        )

    def _handle_diagnose(self) -> None:
        params = self._read_params()

        # /api/diagnose 同时承载多批复核场景的判别式入口：
        # 带 scenario=review_batches 或 review 专属参数（sample_ms/review_ms/
        # batches 等）时转入复核诊断；async 类参数走“采完即返回 round_id”。
        if self._is_review_request(params):
            async_flag = str(
                params.get("async") or params.get("background")
                or params.get("return_round_id") or ""
            ).strip().lower() in ("1", "true", "yes", "on")
            wait_mode = str(params.get("wait") or "").strip().lower()
            if async_flag or wait_mode in ("sampling", "round_id", "async"):
                self._handle_review_async(payload=dict(params))
            else:
                self._handle_review_sync(payload=dict(params))
            return

        mode = (params.get("mode", "both") or "both").strip().lower()
        if mode not in MODES:
            raise ValueError(f"mode 必须是 {MODES} 之一，收到 {mode!r}")
        old_cpu = self._as_int(params, "old_cpu")
        new_cpu = self._as_int(params, "new_cpu")
        frame4_ms = self._as_int(params, "frame4_ms") or 200
        frame_ms = self._as_int(params, "frame_ms") or 20
        offset = self._as_float(params, "migrate_offset_ms")
        if offset is None:
            offset = 25.0

        # 串行执行：每轮独立 ELF 进程；避免并发轮次干扰实测与 CPU 配额
        with RUN_LOCK:
            report = run_diagnosis(
                mode=mode,
                old_cpu=old_cpu,
                new_cpu=new_cpu,
                elf_path=self.elf_path,
                frame4_ms=frame4_ms,
                frame_ms=frame_ms,
                migrate_offset_ms=offset,
                stderr_sink=lambda line: print(
                    f"[elf-stderr] {line}", flush=True
                ),
            )

        # 历史记录（完整单轮报告按 round_id 缓存）
        with HIST_LOCK:
            if report.get("mode") in ("main_only", "group"):
                rid = report.get("round_id")
                if rid:
                    _FULL_REPORTS[rid] = report
                HISTORY.append(_history_summary(report))
            elif report.get("mode") == "both":
                for r in report.get("rounds", []):
                    rid = r.get("round_id")
                    if rid:
                        _FULL_REPORTS[rid] = r
                HISTORY.append(_history_summary(report))
            else:
                HISTORY.append(
                    {
                        "kind": "not_runnable",
                        "created_at": report.get("created_at"),
                        "mode": mode,
                        "runnable": False,
                        "status": report.get("status"),
                        "message_zh": report.get("message_zh"),
                    }
                )

        self._send_json(report, status=200)

    # ---------------- 多批复核诊断 ----------------

    def _review_stderr_sink(self) -> Any:
        return lambda line: print(f"[review-elf-stderr] {line}", flush=True)

    def _handle_review_sync(self, payload: Optional[dict[str, Any]] = None) -> None:
        """同步多批复核诊断：跑完 8 批并返回完整报告。

        默认 lifecycle=as_is（题目“原样试跑”：10ms 采样 / 5ms 复核，
        复现首个建不出复核线程的批号与当时实测值）。
        """
        try:
            if payload is None:
                payload = self._read_request_payload()
            # 显式 lifecycle/profile 缺失时，同步入口默认复现原样缺陷；
            # 但若调用方给了 steady 预设或 30/150 类参数，解析层会按
            # profile/lifecycle 显式值或参数默认（as_is 的 10/5）处理。
            report = review_svc.execute_review_case(
                payload,
                elf_path=self.elf_path,
                stderr_sink=self._review_stderr_sink(),
                default_lifecycle="as_is",
            )
        except review_svc.ReviewRequestError as exc:
            self._send_json(
                {"error": "bad_request", "message": str(exc)}, 400)
            return
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json(
                {"error": "review_diagnosis_failed", "message": str(exc),
                 "trace": traceback.format_exc(limit=6)}, 500)
            return
        self._send_json(report, status=200)

    def _handle_review_async(self, payload: Optional[dict[str, Any]] = None) -> None:
        """异步多批复核 run：8 批采完即返回 round_id（默认 steady 稳态）。

        后台 worker 继续慢复核；进度通过 GET /api/runs/<round_id> 查询。
        """
        try:
            if payload is None:
                payload = self._read_request_payload()
            # 先归一化/校验参数：非法请求立即 400，不启动进程也不空等采样边界
            review_svc.parse_review_payload(
                payload, default_lifecycle="steady")
            run = review_svc.start_async_review_run(
                payload,
                elf_path=self.elf_path,
                stderr_sink=self._review_stderr_sink(),
                default_lifecycle="steady",
            )
            # 等待“8 批全部采完”边界（steady 30ms×8 ≈ 240ms，预算 500ms）；
            # 若 worker 在边界前失败（如 ELF 缺失），提前结束等待。
            deadline = time.monotonic() + 6.0
            while time.monotonic() < deadline:
                if run.holder["sampling_done"].wait(0.05):
                    break
                if run.error is not None or run.wait_done(0.0):
                    break
            snap = run.snapshot()
            # 启动即失败（如 ELF 缺失）时返回 500
            if run.error and snap.get("kind") != "review_batches_report":
                self._send_json(
                    {"error": "review_run_start_failed",
                     "round_id": run.round_id, "message": run.error}, 500)
                return
            self._send_json(snap, status=200)
        except review_svc.ReviewRequestError as exc:
            self._send_json(
                {"error": "bad_request", "message": str(exc)}, 400)
            return
        except ValueError as exc:
            self._send_json(
                {"error": "bad_request", "message": str(exc)}, 400)
            return
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_json(
                {"error": "review_run_failed", "message": str(exc),
                 "trace": traceback.format_exc(limit=6)}, 500)
            return


# round_id -> 完整报告（进程内缓存，供 /api/runs/<id> 查询）
_FULL_REPORTS: dict[str, dict[str, Any]] = {}


def create_server(host: str, port: int, elf_path: Path) -> ThreadingHTTPServer:
    handler = type(
        "ConfiguredHandler",
        (DiagnosticHandler,),
        {"elf_path": elf_path},
    )
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd


def main(argv: Optional[list[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="录波台换核诊断 API（含自有 Linux ELF 样例实跑）"
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("HOST", "0.0.0.0"),
        help="监听地址，默认 0.0.0.0（容器）；本机验证可用 127.0.0.1",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "8080")),
        help="监听端口，默认 8080（或环境变量 PORT）",
    )
    parser.add_argument(
        "--elf",
        type=Path,
        default=Path(os.environ.get("RECORDER_ELF", str(DEFAULT_ELF))),
        help="ELF 样例路径",
    )
    args = parser.parse_args(argv)

    httpd = create_server(args.host, args.port, args.elf.resolve())
    print(
        f"[recorder-diag] API listening on http://{args.host}:{args.port} "
        f"(elf={args.elf.resolve()}, version={__version__})",
        flush=True,
    )

    import signal

    def _shutdown(signum: int, _frame: Any) -> None:  # noqa: ANN401
        print(f"[recorder-diag] received signal {signum}, shutting down",
              flush=True)
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        httpd.server_close()
        print("[recorder-diag] server closed", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
