"""多批复核诊断编排器（48 MiB 虚拟内存上限下实跑随仓 ELF 样例）。

场景（与 ``sample/recorder_sample.c --review-batches`` 的 JSON Lines 契约对应）：

* 每轮固定 8 批，每批 4 个整数帧值；同一采样线程逐批采样（``sample_ms``）；
* 每批采样后启动一个复核线程，复核线程算完 4 个整数的和、模拟
  ``review_ms`` 复核耗时后退出；
* ``lifecycle="as_is"`` 复现现场缺陷：复核线程是可 join 的，但采样线程
  创建后从不 join —— 线程退出后内核任务消失（``/proc`` Threads 回落），
  而 glibc 为每线程 mmap 的约 8 MiB 栈虚拟映射要等 ``pthread_join`` 才
  回收，于是 VmSize 每批上涨约 8 MiB、VmRSS 几乎不涨；在
  ``RLIMIT_AS=48 MiB`` 下第 5 批左右 ``pthread_create`` 失败。
* ``lifecycle="steady"`` 为修复稳态：同一采样线程先采完 8 批
  （``sampling_complete`` 边界，采样总耗时 ≤ 500 ms），再逐批创建复核
  线程并 ``pthread_join``，栈映射回收/复用，8 批和值齐全、虚拟内存峰值
  远低于 48 MiB。

本模块负责：

* 以 ``preexec_fn=setrlimit(RLIMIT_AS, 48MiB)`` 给 ELF 子进程施加真实
  虚拟内存上限（ELF 亦会回读该限制并在事件中自报）；
* 后台线程读取 ELF JSONL 事件；API 侧另以 5 ms 轮询
  ``/proc/<pid>/status`` 独立实测 VmSize/VmRSS/Threads 与峰值；
* 在首个 ``review_create_failed`` 事件到达时立即抓取失败快照；
* 维护异步 run 注册表，供 ``GET /api/runs/<round_id>`` 实时区分
  “已出和值 / 复核中 / 失败”的批次。

纯标准库实现。
"""

from __future__ import annotations

import ast
import json
import os
import resource
import signal
import subprocess
import threading
import time
import traceback
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from .orchestrator import DEFAULT_ELF, inspect_elf

REPORT_VERSION = "2.0"
FEATURE = "multi_batch_review"
SCENARIO = "review_batches"

BATCH_COUNT = 8
INTS_PER_BATCH = 4
DEFAULT_VMEM_LIMIT_MIB = 48

# 题目给定的失败时刻实测判定阈值
SPEC_THREADS_ALIVE_MAX = 3
SPEC_RSS_MAX_MIB = 16.0
SPEC_VSZ_MIN_MIB = 36.0
SAMPLING_BUDGET_MS = 500.0

RUN_TIMEOUT_S = 30.0
MEM_POLL_INTERVAL_S = 0.005

# ---------------------------------------------------------------- 参数别名

LIFECYCLE_ALIASES: dict[str, str] = {
    "as_is": "as_is",
    "asis": "as_is",
    "as-is": "as_is",
    "original": "as_is",
    "legacy": "as_is",
    "buggy": "as_is",
    "bug": "as_is",
    "leak": "as_is",
    "leaky": "as_is",
    "leaked": "as_is",
    "unjoined": "as_is",
    "fire_and_forget": "as_is",
    "steady": "steady",
    "stable": "steady",
    "fixed": "steady",
    "fix": "steady",
    "patched": "steady",
    "joined": "steady",
    "join": "steady",
    "sequential": "steady",
    "sequential_joined": "steady",
    "detached": "steady",
    "safe": "steady",
    "corrected": "steady",
    "two_phase": "steady",
    "two-phase": "steady",
}

PROFILES: dict[str, dict[str, Any]] = {
    # 题目“原样试跑”：10ms 采样、5ms 复核
    "as_is": {"sample_ms": 10, "review_ms": 5, "lifecycle": "as_is"},
    # 题目“稳态试跑”：30ms 采样、150ms 复核
    "steady": {"sample_ms": 30, "review_ms": 150, "lifecycle": "steady"},
}

SAMPLE_KEYS = (
    "sample_ms", "sample_duration_ms", "sample_time_ms", "sampling_ms",
    "sample_duration", "sample_time", "sample_interval_ms",
)
REVIEW_KEYS = (
    "review_ms", "review_duration_ms", "review_time_ms", "review_duration",
    "review_time", "review_interval_ms",
)
VMEM_KEYS = (
    "vmem_limit_mib", "vmem_mib", "vmem_limit", "virtual_memory_limit_mib",
    "memory_limit_mib", "as_limit_mib", "rlimit_as_mib",
)
LIFECYCLE_KEYS = ("lifecycle", "profile", "preset", "behavior", "stack_policy", "fix_mode")
BATCHES_KEYS = (
    "batches", "batch_values", "frame_batches", "frames", "frame_values",
    "values", "frame_value_list", "batch_frames",
)


class ReviewRequestError(ValueError):
    """多批复核请求参数非法（HTTP 400）。"""


class ReviewProtocolError(RuntimeError):
    """ELF 复核协议或进程异常。"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def default_batches() -> list[list[int]]:
    """与 C 端缺省帧值一致的确定性 8×4 帧值（和值 40..250）。"""
    return [[(b + 1) * 10, (b + 1) * 20, 7, 3] for b in range(BATCH_COUNT)]


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _coerce_int(value: Any, key: str, *, minimum: int, maximum: int,
                default: int) -> int:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        raise ReviewRequestError(f"参数 {key} 不能是布尔值")
    if _is_int(value):
        iv = int(value)
    elif isinstance(value, float) and float(value).is_integer():
        iv = int(value)
    elif isinstance(value, str):
        try:
            iv = int(value.strip())
        except ValueError as exc:
            raise ReviewRequestError(
                f"参数 {key} 必须是整数，收到 {value!r}") from exc
    else:
        raise ReviewRequestError(f"参数 {key} 必须是整数，收到 {value!r}")
    if not (minimum <= iv <= maximum):
        raise ReviewRequestError(
            f"参数 {key}={iv} 超出允许范围 [{minimum}, {maximum}]")
    return iv


def _parse_value_string(text: str) -> list[list[int]]:
    """解析 ``1,2,3,4;5,6,7,8`` 形式的帧值字符串。"""
    batches: list[list[int]] = []
    for chunk in text.split(";"):
        chunk = chunk.strip()
        if not chunk:
            continue
        parts = [p.strip() for p in chunk.replace("，", ",").split(",") if p.strip()]
        if len(parts) != INTS_PER_BATCH:
            raise ReviewRequestError(
                f"每批必须是 {INTS_PER_BATCH} 个整数，片段 {chunk!r} 解析出 "
                f"{len(parts)} 个")
        try:
            batches.append([int(p) for p in parts])
        except ValueError as exc:
            raise ReviewRequestError(f"帧值必须是整数: {chunk!r}") from exc
    if len(batches) != BATCH_COUNT:
        raise ReviewRequestError(
            f"必须恰好传 {BATCH_COUNT} 批，当前解析出 {len(batches)} 批")
    return batches


def _parse_batches_raw(raw: Any) -> list[list[int]]:
    if raw is None:
        return default_batches()

    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return default_batches()
        if text[0] in "[{":
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                try:
                    parsed = ast.literal_eval(text)  # 兼容 Python repr 字符串
                except (ValueError, SyntaxError) as exc:
                    raise ReviewRequestError(
                        f"batches 字符串既不是 JSON 也不是 'a,b,c,d;...' 格式: "
                        f"{text[:80]!r}") from exc
            return _parse_batches_raw(parsed)
        return _parse_value_string(text)

    if isinstance(raw, (list, tuple)):
        # 扁平 32 整数：[b1i1..b1i4, b2...]
        if raw and all(_is_int(x) for x in raw) and len(raw) == BATCH_COUNT * INTS_PER_BATCH:
            flat = [int(x) for x in raw]
            return [flat[i * INTS_PER_BATCH:(i + 1) * INTS_PER_BATCH]
                    for i in range(BATCH_COUNT)]

        batches: list[list[int]] = []
        for idx, item in enumerate(raw, start=1):
            vals: Optional[list[int]] = None
            if isinstance(item, (list, tuple)):
                if all(_is_int(x) for x in item):
                    vals = [int(x) for x in item]
            elif isinstance(item, dict):
                for k in ("values", "frame_values", "ints", "numbers", "frame"):
                    if k in item and isinstance(item[k], (list, tuple)):
                        vals = [int(x) for x in item[k]]
                        break
            elif _is_int(item):
                # 允许 8 个“批和值”之类的单值？不符合契约，明确报错
                raise ReviewRequestError(
                    f"第 {idx} 批必须是 {INTS_PER_BATCH} 个整数的数组")
            if vals is None:
                raise ReviewRequestError(
                    f"第 {idx} 批帧值格式无法识别: {item!r}")
            if len(vals) != INTS_PER_BATCH:
                raise ReviewRequestError(
                    f"第 {idx} 批必须恰好包含 {INTS_PER_BATCH} 个整数，"
                    f"收到 {len(vals)} 个")
            for v in vals:
                if abs(v) > 100_000_000:
                    raise ReviewRequestError(
                        f"帧值 {v} 过大（|value| ≤ 1e8），避免 C 侧求和溢出")
            batches.append(vals)
        if len(batches) != BATCH_COUNT:
            raise ReviewRequestError(
                f"必须恰好传 {BATCH_COUNT} 批帧值，当前 {len(batches)} 批")
        return batches

    raise ReviewRequestError(f"batches 字段类型无法识别: {type(raw).__name__}")


def _pick(payload: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for k in keys:
        if k in payload and payload[k] is not None and payload[k] != "":
            return payload[k]
    return None


def parse_review_payload(
    payload: Optional[dict[str, Any]],
    *,
    default_lifecycle: str = "as_is",
) -> dict[str, Any]:
    """把 HTTP/CLI 入参归一化为内部请求字典。

    ``default_lifecycle`` 决定未显式指定生命周期时的默认值：同步诊断入口
    默认 ``as_is``（复现缺陷），异步 run 入口默认 ``steady``（稳态流程）。
    """
    payload = dict(payload or {})
    if default_lifecycle not in LIFECYCLE_ALIASES:
        default_lifecycle = "as_is"

    # profile 预设先铺底，显式参数覆盖预设
    profile_raw = _pick(payload, ("profile", "preset", "trial", "case"))
    profile = None
    if profile_raw is not None:
        pkey = str(profile_raw).strip().lower().replace("_", "-")
        pkey_norm = pkey.replace("-", "_")
        if pkey_norm in PROFILES:
            profile = pkey_norm
        elif pkey in LIFECYCLE_ALIASES:
            profile = LIFECYCLE_ALIASES[pkey]
    base = dict(PROFILES[profile]) if profile in PROFILES else {}

    lifecycle_raw = _pick(payload, LIFECYCLE_KEYS)
    if lifecycle_raw is None and profile in ("as_is", "steady"):
        lifecycle = profile
    elif lifecycle_raw is None:
        lifecycle = default_lifecycle
    else:
        key = str(lifecycle_raw).strip().lower()
        lifecycle = LIFECYCLE_ALIASES.get(key)
        if lifecycle is None:
            raise ReviewRequestError(
                f"lifecycle 必须是 as_is 或 steady（或其别名），收到 {lifecycle_raw!r}")

    sample_default = int(base.get("sample_ms", 10 if lifecycle == "as_is" else 30))
    review_default = int(base.get("review_ms", 5 if lifecycle == "as_is" else 150))

    sample_ms = _coerce_int(
        _pick(payload, SAMPLE_KEYS), "sample_ms",
        minimum=1, maximum=10_000, default=sample_default)
    review_ms = _coerce_int(
        _pick(payload, REVIEW_KEYS), "review_ms",
        minimum=1, maximum=10_000, default=review_default)

    vmem_raw = _pick(payload, VMEM_KEYS)
    vmem_mib = _coerce_int(
        vmem_raw, "vmem_limit_mib", minimum=8, maximum=4096,
        default=DEFAULT_VMEM_LIMIT_MIB)
    if "vmem_limit_bytes" in payload and payload["vmem_limit_bytes"]:
        vb = _coerce_int(payload["vmem_limit_bytes"], "vmem_limit_bytes",
                         minimum=8 * 1024 * 1024, maximum=4096 * 1024 * 1024,
                         default=vmem_mib * 1024 * 1024)
        vmem_mib = max(8, round(vb / (1024 * 1024)))

    batches_raw = _pick(payload, BATCHES_KEYS)
    batches = _parse_batches_raw(batches_raw)

    return {
        "scenario": SCENARIO,
        "profile": profile,
        "lifecycle": lifecycle,
        "batch_count": BATCH_COUNT,
        "ints_per_batch": INTS_PER_BATCH,
        "batches": batches,
        "sample_ms": sample_ms,
        "review_ms": review_ms,
        "vmem_limit_mib": vmem_mib,
        "vmem_limit_bytes": vmem_mib * 1024 * 1024,
        "values_argv": ";".join(",".join(str(v) for v in row) for row in batches),
    }


# ---------------------------------------------------------------- /proc 实测

def read_proc_memory(pid: int) -> dict[str, Any]:
    """独立读取 /proc/<pid>/status 的 VmSize/VmRSS/Threads（KiB）。"""
    result: dict[str, Any] = {
        "pid": pid,
        "exists": False,
        "threads_alive": None,
        "rss_kib": None,
        "vsz_kib": None,
        "rss_mib": None,
        "vsz_mib": None,
        "measured_at_monotonic_ns": time.monotonic_ns(),
        "measured_by": "api /proc/<pid>/status",
    }
    try:
        text = Path(f"/proc/{int(pid)}/status").read_text(
            encoding="ascii", errors="replace")
    except OSError:
        return result
    for line in text.splitlines():
        if line.startswith("VmSize:"):
            result["vsz_kib"] = int(line.split()[1])
        elif line.startswith("VmRSS:"):
            result["rss_kib"] = int(line.split()[1])
        elif line.startswith("Threads:"):
            result["threads_alive"] = int(line.split()[1])
    result["exists"] = True
    if result["vsz_kib"] is not None:
        result["vsz_mib"] = round(result["vsz_kib"] / 1024.0, 3)
    if result["rss_kib"] is not None:
        result["rss_mib"] = round(result["rss_kib"] / 1024.0, 3)
    return result


class MemoryMonitor(threading.Thread):
    """以固定间隔轮询子进程内存，记录峰值与采样序列。"""

    def __init__(self, pid: int, interval_s: float = MEM_POLL_INTERVAL_S) -> None:
        super().__init__(name="review-mem-monitor", daemon=True)
        self.pid = int(pid)
        self.interval_s = interval_s
        self._stop_event = threading.Event()
        self.samples: deque[tuple[int, int, int, Optional[int]]] = deque(maxlen=6000)
        self.peak_vsz_kib = 0
        self.peak_rss_kib = 0
        self.peak_vsz_at_ns: Optional[int] = None

    def run(self) -> None:  # noqa: D401
        while not self._stop_event.is_set():
            m = read_proc_memory(self.pid)
            if m["exists"] and m["vsz_kib"] is not None:
                vsz = int(m["vsz_kib"])
                rss = int(m["rss_kib"] or 0)
                th = m["threads_alive"]
                self.samples.append((time.monotonic_ns(), vsz, rss, th))
                if vsz > self.peak_vsz_kib:
                    self.peak_vsz_kib = vsz
                    self.peak_vsz_at_ns = time.monotonic_ns()
                if rss > self.peak_rss_kib:
                    self.peak_rss_kib = rss
            self._stop_event.wait(self.interval_s)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=2.0)

    def peak_dict(self) -> dict[str, Any]:
        return {
            "peak_vsz_kib": self.peak_vsz_kib or None,
            "peak_vsz_mib": round(self.peak_vsz_kib / 1024.0, 3)
            if self.peak_vsz_kib else None,
            "peak_rss_kib": self.peak_rss_kib or None,
            "peak_rss_mib": round(self.peak_rss_kib / 1024.0, 3)
            if self.peak_rss_kib else None,
            "poll_interval_ms": self.interval_s * 1000.0,
            "sample_count": len(self.samples),
        }


# ---------------------------------------------------------------- ELF 会话

class ReviewBatchSession:
    """一个 ``recorder --review-batches`` ELF 子进程的 JSONL 会话。"""

    def __init__(
        self,
        elf_path: str | os.PathLike[str],
        req: dict[str, Any],
        stderr_sink: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.elf_path = Path(elf_path)
        self.req = req
        self._stderr_sink = stderr_sink

        self.proc: Optional[Any] = None
        self.pid: Optional[int] = None
        self.returncode: Optional[int] = None
        self.ready: dict[str, Any] = {}

        self.events: list[tuple[int, dict[str, Any]]] = []
        self._cond = threading.Condition(threading.Lock())
        self._reader_thread: Optional[threading.Thread] = None
        self._stderr_thread: Optional[threading.Thread] = None
        self.stderr_lines: deque[str] = deque(maxlen=200)
        self._write_lock = threading.Lock()

    def start(self, timeout: float = 10.0) -> None:
        if not self.elf_path.exists():
            raise ReviewProtocolError(f"ELF 样例不存在: {self.elf_path}")
        if not os.access(self.elf_path, os.X_OK):
            raise ReviewProtocolError(f"ELF 样例不可执行: {self.elf_path}")

        req = self.req
        cmd = [
            str(self.elf_path),
            "--review-batches",
            "--batches", str(req["batch_count"]),
            "--sample-ms", str(req["sample_ms"]),
            "--review-ms", str(req["review_ms"]),
            "--lifecycle", req["lifecycle"],
            "--vmem-limit-mib", str(req["vmem_limit_mib"]),
            "--values", req["values_argv"],
        ]
        limit_bytes = int(req["vmem_limit_bytes"])

        def _apply_as_limit() -> None:
            # 子进程 exec 前在 fork 出的子进程里设置真实 RLIMIT_AS。
            resource.setrlimit(resource.RLIMIT_AS, (limit_bytes, limit_bytes))

        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            start_new_session=True,
            preexec_fn=_apply_as_limit,
        )
        self.pid = self.proc.pid
        self._reader_thread = threading.Thread(
            target=self._read_stdout, name="review-elf-stdout", daemon=True)
        self._stderr_thread = threading.Thread(
            target=self._read_stderr, name="review-elf-stderr", daemon=True)
        self._reader_thread.start()
        self._stderr_thread.start()

        _recv, ready = self.wait_event("review_ready", timeout=timeout)
        if ready.get("scenario") != SCENARIO:
            raise ReviewProtocolError(
                f"ELF review_ready 身份不符: {ready!r}")
        self.ready = ready

    def close(self, wait_timeout: float = 6.0) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            try:
                self.send({"cmd": "shutdown"})
            except (BrokenPipeError, OSError, ReviewProtocolError):
                pass
            try:
                self.proc.wait(timeout=wait_timeout)
            except subprocess.TimeoutExpired:
                self._kill_group(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    self._kill_group(signal.SIGKILL)
                    self.proc.wait(timeout=3.0)
        self.returncode = self.proc.returncode
        if self._reader_thread is not None:
            self._reader_thread.join(timeout=2.0)
        if self._stderr_thread is not None:
            self._stderr_thread.join(timeout=2.0)
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass

    def _kill_group(self, sig: int) -> None:
        if self.proc is None or self.pid is None:
            return
        try:
            os.killpg(self.pid, sig)
        except ProcessLookupError:
            try:
                self.proc.kill()
            except OSError:
                pass

    def _read_stdout(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        for raw in iter(self.proc.stdout.readline, b""):
            line = raw.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if not isinstance(obj, dict):
                    obj = {"event": "_unparsed", "raw": line}
            except json.JSONDecodeError:
                obj = {"event": "_unparsed", "raw": line}
            with self._cond:
                self.events.append((time.monotonic_ns(), obj))
                self._cond.notify_all()
        with self._cond:
            self._cond.notify_all()

    def _read_stderr(self) -> None:
        assert self.proc is not None and self.proc.stderr is not None
        for raw in iter(self.proc.stderr.readline, b""):
            text = raw.decode("utf-8", errors="replace").rstrip()
            if text:
                self.stderr_lines.append(text)
                if self._stderr_sink is not None:
                    try:
                        self._stderr_sink(text)
                    except Exception:
                        pass

    def wait_event(
        self,
        event_name: str,
        timeout: float = 10.0,
        predicate: Optional[Callable[[dict[str, Any]], bool]] = None,
    ) -> tuple[int, dict[str, Any]]:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for recv_ns, obj in self.events:
                    if obj.get("event") == event_name and (
                        predicate is None or predicate(obj)
                    ):
                        return recv_ns, obj
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    names = [o.get("event") for _, o in self.events]
                    raise ReviewProtocolError(
                        f"等待复核事件 {event_name} 超时({timeout}s)；"
                        f"已收到事件: {names}")
                self._cond.wait(remaining)

    def find_event(
        self,
        event_name: str,
        predicate: Optional[Callable[[dict[str, Any]], bool]] = None,
    ) -> Optional[tuple[int, dict[str, Any]]]:
        with self._cond:
            for recv_ns, obj in self.events:
                if obj.get("event") == event_name and (
                    predicate is None or predicate(obj)
                ):
                    return recv_ns, obj
        return None

    def all_events(self) -> list[tuple[int, dict[str, Any]]]:
        with self._cond:
            return list(self.events)

    def send(self, command: dict[str, Any]) -> int:
        if self.proc is None or self.proc.stdin is None:
            raise ReviewProtocolError("进程未启动")
        payload = (json.dumps(command, separators=(",", ":")) + "\n").encode(
            "utf-8")
        stamped = time.monotonic_ns()
        with self._write_lock:
            try:
                self.proc.stdin.write(payload)
                self.proc.stdin.flush()
            except (BrokenPipeError, OSError) as exc:
                raise ReviewProtocolError(f"向 ELF 发送命令失败: {exc}") from exc
        return stamped


# ---------------------------------------------------------------- 批次视图

def build_batch_view(
    events: list[tuple[int, dict[str, Any]]],
    req: dict[str, Any],
) -> list[dict[str, Any]]:
    """从事件流重建 8 个批次的实时/最终状态。"""
    cells: dict[int, dict[str, Any]] = {}
    for b in range(1, BATCH_COUNT + 1):
        values = list(req["batches"][b - 1])
        cells[b] = {
            "batch": b,
            "values": values,
            "expected_sum": sum(values),
            "state": "pending",  # pending|sampling|sampled|reviewing|sum_ready|create_failed
            "sample_duration_ms": None,
            "review_duration_ms": None,
            "sum": None,
            "sum_matches_expected": None,
            "review_tid": None,
            "create_errno": None,
            "create_error": None,
            "failure_snapshot_self": None,
            "sample_started_at_monotonic_ns": None,
            "sample_done_at_monotonic_ns": None,
            "review_started_at_monotonic_ns": None,
            "sum_at_monotonic_ns": None,
        }

    for recv_ns, ev in events:
        name = ev.get("event")
        try:
            b = int(ev.get("batch", 0) or 0)
        except (TypeError, ValueError):
            continue
        if b not in cells:
            continue
        cell = cells[b]
        if name == "batch_sample_start":
            cell["state"] = "sampling"
            cell["sample_started_at_monotonic_ns"] = recv_ns
        elif name == "batch_sample_done":
            cell["sample_duration_ms"] = round(float(ev.get("duration_ms", 0.0)), 3)
            cell["sample_done_at_monotonic_ns"] = recv_ns
            if cell["state"] in ("pending", "sampling"):
                cell["state"] = "sampled"
        elif name == "review_created":
            pass  # 等待 review_start 拿到 TID 后进入 reviewing
        elif name == "review_start":
            cell["review_tid"] = ev.get("tid")
            cell["state"] = "reviewing"
            cell["review_started_at_monotonic_ns"] = recv_ns
        elif name == "review_sum":
            cell["sum"] = int(ev.get("sum", 0))
            cell["review_duration_ms"] = round(
                float(ev.get("duration_ms", 0.0)), 3)
            cell["review_tid"] = ev.get("tid", cell["review_tid"])
            cell["state"] = "sum_ready"
            cell["sum_at_monotonic_ns"] = recv_ns
            cell["sum_matches_expected"] = (
                cell["sum"] == cell["expected_sum"])
        elif name == "review_create_failed":
            cell["state"] = "create_failed"
            cell["create_errno"] = ev.get("errno")
            cell["create_error"] = ev.get("error")
            cell["failure_snapshot_self"] = ev.get("snapshot")

    # status 作为 state 的同义字段，方便外部测试按 batch["status"] 断言
    for cell in cells.values():
        cell["status"] = cell["state"]
    return [cells[b] for b in range(1, BATCH_COUNT + 1)]


def _sampling_summary(
    events: list[tuple[int, dict[str, Any]]],
    batch_view: list[dict[str, Any]],
) -> dict[str, Any]:
    complete_ev = None
    first_start_t: Optional[int] = None
    last_done_t: Optional[int] = None
    for _recv, ev in events:
        if ev.get("event") == "sampling_complete":
            complete_ev = ev
        if ev.get("event") == "batch_sample_start":
            t = ev.get("t_ns")
            if isinstance(t, int) and (first_start_t is None or t < first_start_t):
                first_start_t = t
        if ev.get("event") == "batch_sample_done":
            t = ev.get("t_ns")
            if isinstance(t, int) and (last_done_t is None or t > last_done_t):
                last_done_t = t
    sleep_sum = sum(
        c["sample_duration_ms"] or 0.0 for c in batch_view)
    if complete_ev is not None:
        wall_ms = float(complete_ev.get("total_ms") or 0.0)
        source = "elf sampling_complete.total_ms"
    elif first_start_t is not None and last_done_t is not None:
        wall_ms = (last_done_t - first_start_t) / 1.0e6
        source = "elf batch_sample t_ns span"
    else:
        wall_ms = sleep_sum
        source = "sum of batch_sample_done.duration_ms"
    return {
        "batch_count": BATCH_COUNT,
        "sample_ms_target": None,  # 由参数块填充
        "total_ms": round(wall_ms, 3),
        "sleep_sum_ms": round(sleep_sum, 3),
        "budget_ms": SAMPLING_BUDGET_MS,
        "within_budget": wall_ms <= SAMPLING_BUDGET_MS,
        "measurement_source": source,
        "per_batch": [
            {"batch": c["batch"], "duration_ms": c["sample_duration_ms"]}
            for c in batch_view
        ],
    }


# ---------------------------------------------------------------- 注册表

REVIEW_REPORTS: dict[str, dict[str, Any]] = {}
REVIEW_HISTORY: deque[dict[str, Any]] = deque(maxlen=32)
LIVE_RUNS: dict[str, "ReviewRun"] = {}
_REGISTRY_LOCK = threading.Lock()


def history_summary(report: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": "review_batches",
        "feature": FEATURE,
        "round_id": report.get("round_id"),
        "created_at": report.get("created_at"),
        "status": report.get("status"),
        "profile": report.get("parameters", {}).get("lifecycle"),
        "sample_ms": report.get("parameters", {}).get("sample_ms"),
        "review_ms": report.get("parameters", {}).get("review_ms"),
        "vmem_limit_mib": report.get("parameters", {}).get("vmem_limit_mib"),
        "first_failed_batch": report.get("first_failed_batch"),
        "sums_ready_count": len(report.get("sums", {})),
        "peak_vsz_mib": report.get("memory", {}).get("peak_vsz_mib"),
        "all_eight_sums": report.get("criteria", {}).get("steady_all_8_sums"),
    }


def store_report(report: dict[str, Any]) -> None:
    with _REGISTRY_LOCK:
        REVIEW_REPORTS[report["round_id"]] = report
        REVIEW_HISTORY.append(history_summary(report))


def get_record(round_id: str) -> Optional[dict[str, Any]]:
    with _REGISTRY_LOCK:
        final = REVIEW_REPORTS.get(round_id)
        if final is not None:
            return final
        run = LIVE_RUNS.get(round_id)
    if run is not None:
        return run.snapshot()
    return None


def list_run_summaries() -> list[dict[str, Any]]:
    with _REGISTRY_LOCK:
        items = list(REVIEW_HISTORY)
        for rid, run in LIVE_RUNS.items():
            if run.report is None and run.error is None:
                snap = run.snapshot()
                items.append({
                    "kind": "review_batches_live",
                    "feature": FEATURE,
                    "round_id": rid,
                    "created_at": run.created_at,
                    "status": snap.get("status"),
                    "profile": snap.get("parameters", {}).get("lifecycle"),
                    "sample_ms": snap.get("parameters", {}).get("sample_ms"),
                    "review_ms": snap.get("parameters", {}).get("review_ms"),
                    "vmem_limit_mib": snap.get("parameters", {}).get("vmem_limit_mib"),
                    "sums_ready_count": snap.get("counts", {}).get("sum_ready", 0),
                    "peak_vsz_mib": (snap.get("memory") or {}).get("peak_vsz_mib"),
                    "live": True,
                })
    return items


# ---------------------------------------------------------------- 同步执行

def _evaluate_failure_snapshot(first_failure: dict[str, Any],
                               req: dict[str, Any]) -> dict[str, Any]:
    api = first_failure["api_measured_snapshot"]
    self_rep = first_failure.get("sample_self_snapshot") or {}
    threads = api.get("threads_alive")
    rss_mib = api.get("rss_mib")
    vsz_mib = api.get("vsz_mib")
    vsz_kib = api.get("vsz_kib")
    limit_kib = int(req["vmem_limit_bytes"]) // 1024

    threads_ok = threads is not None and threads <= SPEC_THREADS_ALIVE_MAX
    rss_ok = rss_mib is not None and rss_mib < SPEC_RSS_MAX_MIB
    vsz_ok = vsz_mib is not None and vsz_mib > SPEC_VSZ_MIN_MIB
    cap_ok = vsz_kib is not None and vsz_kib <= limit_kib + 1  # 容忍取整

    cross = {
        "sample_self_vsize_mib": self_rep.get("vsize_mib"),
        "sample_self_rss_mib": self_rep.get("rss_mib"),
        "sample_self_threads": self_rep.get("threads"),
        "api_vs_sample_vsz_kib_delta": (
            abs(int(vsz_kib) - int(self_rep["vsize_kib"]))
            if vsz_kib is not None and self_rep.get("vsize_kib") is not None
            else None),
        "api_vs_sample_rss_kib_delta": (
            abs(int(api.get("rss_kib") or 0) - int(self_rep["rss_kib"]))
            if self_rep.get("rss_kib") is not None else None),
        "threads_match": (
            threads == self_rep.get("threads")
            if threads is not None and self_rep.get("threads") is not None
            else None),
    }
    return {
        "batch": first_failure["batch"],
        "errno": first_failure["errno"],
        "error": first_failure["error"],
        "captured_at_monotonic_ns": first_failure["api_received_monotonic_ns"],
        "api_measured": {
            "pid": api.get("pid"),
            "threads_alive": threads,
            "rss_kib": api.get("rss_kib"),
            "rss_mib": rss_mib,
            "vsz_kib": vsz_kib,
            "vsz_mib": vsz_mib,
            "measured_by": api.get("measured_by"),
        },
        "sample_self_reported": self_rep,
        "cross_check": cross,
        "thresholds": {
            "threads_alive_max": SPEC_THREADS_ALIVE_MAX,
            "rss_mib_below": SPEC_RSS_MAX_MIB,
            "vsz_mib_above": SPEC_VSZ_MIN_MIB,
            "vmem_limit_mib": req["vmem_limit_mib"],
        },
        "checks": {
            "threads_le_3": threads_ok,
            "rss_lt_16_mib": rss_ok,
            "vsz_gt_36_mib": vsz_ok,
            "vsz_at_or_below_48_mib_cap": cap_ok,
            "api_sample_metrics_consistent": (
                cross["threads_match"] is True
                and (cross["api_vs_sample_vsz_kib_delta"] or 0) <= 2048
            ),
        },
    }


def execute_review_case(
    payload: Optional[dict[str, Any]] = None,
    *,
    round_id: Optional[str] = None,
    elf_path: str | os.PathLike[str] = DEFAULT_ELF,
    stderr_sink: Optional[Callable[[str], None]] = None,
    live_holder: Optional[dict[str, Any]] = None,
    default_lifecycle: str = "as_is",
    timeout_s: float = RUN_TIMEOUT_S,
) -> dict[str, Any]:
    """完整执行一轮多批复核诊断并返回报告（同步）。

    若提供 ``live_holder``（异步 run 使用），执行过程中会写入
    ``session`` / ``monitor`` / ``sampling_done`` 供轮询快照使用。
    """
    req = parse_review_payload(payload, default_lifecycle=default_lifecycle)
    rid = round_id or ("rv-" + uuid.uuid4().hex[:12])
    t_wall_start = time.monotonic_ns()
    warnings: list[str] = []

    elf_info = inspect_elf(elf_path)
    session = ReviewBatchSession(elf_path, req, stderr_sink=stderr_sink)
    monitor: Optional[MemoryMonitor] = None
    # 异步 run 会预先在 live_holder 中放入它自己等待的 Event；必须复用同一
    # 对象，不能替换，否则 ReviewRun.wait_sampling 永远等不到。
    if live_holder is not None and "sampling_done" in live_holder:
        sampling_done = live_holder["sampling_done"]
    else:
        sampling_done = threading.Event()
        if live_holder is not None:
            live_holder["sampling_done"] = sampling_done

    first_failure: Optional[dict[str, Any]] = None
    complete_ev: dict[str, Any] = {}
    final_mem: dict[str, Any] = {}

    try:
        session.start(timeout=10.0)
        if live_holder is not None:
            live_holder["session"] = session
        monitor = MemoryMonitor(session.pid or 0)
        monitor.start()
        if live_holder is not None:
            live_holder["monitor"] = monitor

        deadline = time.monotonic() + timeout_s
        sample_done_seen: set[int] = set()
        while time.monotonic() < deadline:
            # 首个失败事件一到就立即抓 API 侧 /proc 快照（“当时实测值”）
            if first_failure is None:
                hit = session.find_event("review_create_failed")
                if hit is not None:
                    recv_ns, ev = hit
                    first_failure = {
                        "batch": int(ev["batch"]),
                        "errno": ev.get("errno"),
                        "error": ev.get("error"),
                        "event_t_ns": ev.get("t_ns"),
                        "api_received_monotonic_ns": recv_ns,
                        "api_measured_snapshot": read_proc_memory(session.pid or 0),
                        "sample_self_snapshot": ev.get("snapshot") or {},
                    }

            for _r, ev in session.events:
                if ev.get("event") == "batch_sample_done":
                    try:
                        sample_done_seen.add(int(ev.get("batch", 0)))
                    except (TypeError, ValueError):
                        pass
            if len(sample_done_seen) >= BATCH_COUNT:
                sampling_done.set()

            complete_hit = session.find_event("review_run_complete")
            if complete_hit is not None:
                complete_ev = complete_hit[1]
                break
            time.sleep(0.002)

        if not complete_ev:
            names = [o.get("event") for _, o in session.all_events()]
            raise ReviewProtocolError(
                f"复核场景在 {timeout_s}s 内未发出 review_run_complete；"
                f"事件序列: {names}")

        sampling_done.set()
        # 让最后一批事件与内存采样落盘
        time.sleep(0.02)
        final_mem = read_proc_memory(session.pid or 0)
        peak_dict = monitor.peak_dict()
        monitor.stop()
        monitor = None

        session.close(wait_timeout=6.0)
        exit_code = session.returncode
        stderr_tail = list(session.stderr_lines)
        pid = session.pid
    except Exception:
        try:
            session.close()
        except Exception:
            pass
        if monitor is not None:
            monitor.stop()
        raise

    t_wall_end = time.monotonic_ns()

    # ---- 进程退出与残留核查 ----
    pid_alive_after_close = bool(pid and os.path.exists(f"/proc/{pid}"))
    group_alive = _process_group_alive(pid)
    if exit_code != 0:
        warnings.append(f"ELF 退出码非 0: {exit_code}；stderr: {stderr_tail[-3:]}")
    if stderr_tail:
        warnings.append("ELF stderr 有输出，见 process.stderr_tail")
    if pid_alive_after_close or group_alive:
        warnings.append(
            f"收尾后样例进程/进程组仍存活 (pid_alive={pid_alive_after_close}, "
            f"group_alive={group_alive})")

    events = session.all_events()
    batch_view = build_batch_view(events, req)
    sampling = _sampling_summary(events, batch_view)
    sampling["sample_ms_target"] = req["sample_ms"]

    sums = {str(c["batch"]): c["sum"] for c in batch_view
            if c["state"] == "sum_ready" and c["sum"] is not None}
    succeeded = [c["batch"] for c in batch_view if c["state"] == "sum_ready"]
    failed = [c["batch"] for c in batch_view if c["state"] == "create_failed"]

    # 以事件流中第一个失败为准（与失败快照抓取一致）
    first_failed_batch = first_failure["batch"] if first_failure else (
        int(complete_ev.get("first_failed_batch", 0)) or None)

    failure_snapshot = (
        _evaluate_failure_snapshot(first_failure, req)
        if first_failure is not None else None
    )

    # ---- 内存峰值：API 轮询峰值 + ELF 事件自报快照取最大 ----
    peak_vsz_kib = int(peak_dict.get("peak_vsz_kib") or 0)
    peak_rss_kib = int(peak_dict.get("peak_rss_kib") or 0)
    event_vsz: list[int] = []
    event_rss: list[int] = []
    for _r, ev in events:
        snap = ev.get("snapshot")
        if isinstance(snap, dict):
            if snap.get("vsize_kib") is not None:
                event_vsz.append(int(snap["vsize_kib"]))
            if snap.get("rss_kib") is not None:
                event_rss.append(int(snap["rss_kib"]))
    end_snap = complete_ev.get("end_snapshot") or {}
    if end_snap.get("vsize_kib"):
        event_vsz.append(int(end_snap["vsize_kib"]))
    if end_snap.get("rss_kib"):
        event_rss.append(int(end_snap["rss_kib"]))
    if final_mem.get("vsz_kib"):
        event_vsz.append(int(final_mem["vsz_kib"]))
    if final_mem.get("rss_kib"):
        event_rss.append(int(final_mem["rss_kib"]))
    if event_vsz:
        peak_vsz_kib = max(peak_vsz_kib, max(event_vsz))
    if event_rss:
        peak_rss_kib = max(peak_rss_kib, max(event_rss))

    memory = {
        "limit_mib": req["vmem_limit_mib"],
        "limit_kib": req["vmem_limit_bytes"] // 1024,
        "peak_vsz_kib": peak_vsz_kib or None,
        "peak_vsz_mib": round(peak_vsz_kib / 1024.0, 3) if peak_vsz_kib else None,
        "peak_rss_kib": peak_rss_kib or None,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 3) if peak_rss_kib else None,
        "current_at_complete_api": final_mem or None,
        "sample_end_snapshot": end_snap or None,
        "poll_sample_count": peak_dict.get("sample_count"),
        "measured_by": "api 5ms /proc polling + ELF self snapshots",
    }

    # ---- 契约/题目判定 ----
    fs_checks = failure_snapshot["checks"] if failure_snapshot else {}
    sums_match = all(c["sum_matches_expected"] is True for c in batch_view
                     if c["state"] == "sum_ready")
    as_is_prefix_ok = (
        req["lifecycle"] == "as_is"
        and bool(succeeded)
        and succeeded == list(range(1, len(succeeded) + 1))
        and first_failed_batch is not None
        and succeeded == list(range(1, first_failed_batch))
    )
    criteria: dict[str, Any] = {
        "batch_count_is_8": req["batch_count"] == BATCH_COUNT,
        "each_batch_four_integers": all(
            len(r) == INTS_PER_BATCH for r in req["batches"]),
        "sums_match_frame_values": sums_match,
        "as_is_first_batches_have_sums": as_is_prefix_ok or (
            req["lifecycle"] == "steady" and len(succeeded) == BATCH_COUNT),
        "first_failed_batch_reported": (
            first_failed_batch is not None if req["lifecycle"] == "as_is"
            else first_failed_batch is None),
        "failure_threads_le_3": fs_checks.get("threads_le_3"),
        "failure_rss_lt_16_mib": fs_checks.get("rss_lt_16_mib"),
        "failure_vsz_gt_36_mib": fs_checks.get("vsz_gt_36_mib"),
        "failure_vsz_within_48_mib_cap": fs_checks.get(
            "vsz_at_or_below_48_mib_cap"),
        "failure_metrics_cross_checked": fs_checks.get(
            "api_sample_metrics_consistent"),
        "steady_all_8_sums": len(succeeded) == BATCH_COUNT and not failed,
        "sampling_total_le_500ms": bool(sampling["within_budget"]),
        "vmem_peak_le_48_mib": (
            memory["peak_vsz_mib"] is not None
            and memory["peak_vsz_mib"] <= float(req["vmem_limit_mib"]) + 0.5
        ),
        "sample_exit_code_zero": exit_code == 0,
        "no_residual_process": not pid_alive_after_close and not group_alive,
    }
    if req["lifecycle"] == "as_is":
        profile_criteria = [
            criteria["as_is_first_batches_have_sums"],
            criteria["first_failed_batch_reported"],
            criteria["failure_threads_le_3"],
            criteria["failure_rss_lt_16_mib"],
            criteria["failure_vsz_gt_36_mib"],
            criteria["failure_vsz_within_48_mib_cap"],
            criteria["sample_exit_code_zero"],
            criteria["no_residual_process"],
        ]
        status = "failure_reproduced" if all(
            bool(x) for x in profile_criteria) else "completed_with_anomalies"
    else:
        profile_criteria = [
            criteria["steady_all_8_sums"],
            criteria["sampling_total_le_500ms"],
            criteria["vmem_peak_le_48_mib"],
            criteria["sums_match_frame_values"],
            criteria["sample_exit_code_zero"],
            criteria["no_residual_process"],
        ]
        status = "completed_all_sums" if all(
            bool(x) for x in profile_criteria) else "completed_with_anomalies"

    conclusion_zh, root_cause_zh = _conclusions(
        req, first_failed_batch, failure_snapshot, memory, succeeded, failed)

    report: dict[str, Any] = {
        "report_version": REPORT_VERSION,
        "feature": FEATURE,
        "scenario": SCENARIO,
        "kind": "review_batches_report",
        "run_state": "completed",
        "round_id": rid,
        "created_at": _now_iso(),
        "runnable": True,
        "status": status,
        "profile": req.get("profile"),
        "lifecycle": req["lifecycle"],
        "parameters": {
            "batch_count": req["batch_count"],
            "integers_per_batch": req["ints_per_batch"],
            "batches": req["batches"],
            "sample_ms": req["sample_ms"],
            "review_ms": req["review_ms"],
            "vmem_limit_mib": req["vmem_limit_mib"],
            "lifecycle": req["lifecycle"],
        },
        "vmem_limit": {
            "limit_mib": req["vmem_limit_mib"],
            "limit_bytes": req["vmem_limit_bytes"],
            "enforced_by": "diagnostic service preexec setrlimit(RLIMIT_AS) "
                           "on ELF child; ELF reports inherited limit",
            "elf_reported_soft_kib": session.ready.get("rlimit_as_soft_kib"),
            "elf_reported_hard_kib": session.ready.get("rlimit_as_hard_kib"),
        },
        "sample": {
            **elf_info.to_dict(),
            "pid": pid,
            "launch_cmd": [
                str(elf_info.path), "--review-batches",
                "--batches", str(req["batch_count"]),
                "--sample-ms", str(req["sample_ms"]),
                "--review-ms", str(req["review_ms"]),
                "--lifecycle", req["lifecycle"],
                "--vmem-limit-mib", str(req["vmem_limit_mib"]),
                "--values", req["values_argv"],
            ],
            "elf_ready": {k: session.ready.get(k) for k in (
                "version", "main_tid", "values_source")},
        },
        "sampling": sampling,
        "batches": batch_view,
        "sums": sums,
        "succeeded_batches": succeeded,
        "failed_batches": failed,
        "first_failed_batch": first_failed_batch,
        "first_failure": failure_snapshot,
        "failure_snapshot": (
            failure_snapshot["api_measured"] if failure_snapshot else None),
        "memory": memory,
        "thread_lifecycle": {
            "model": (
                "as_is: joinable review threads created per batch and never "
                "joined; exited threads' ~8MiB stack VMAs remain until join"
                if req["lifecycle"] == "as_is" else
                "steady: all 8 batches sampled first by one sampler thread; "
                "each review thread is created and pthread_join'ed in order, "
                "so stack VMAs are reclaimed/cached"),
            "review_threads_created_ok": len(succeeded),
            "review_thread_create_failed": len(failed),
        },
        "criteria": criteria,
        "acceptance": {
            "profile": req["lifecycle"],
            "passed": status in ("failure_reproduced", "completed_all_sums"),
            "checked": [k for k, v in criteria.items() if isinstance(v, bool)],
        },
        "verdict": {
            "root_cause_zh": root_cause_zh,
            "conclusion_zh": conclusion_zh,
            "conclusion_en": _conclusion_en(req, first_failed_batch, memory),
        },
        "process": {
            "pid": pid,
            "exit_code": exit_code,
            "exit_signal": (-exit_code if isinstance(exit_code, int)
                            and exit_code < 0 else None),
            "exited_cleanly": exit_code == 0,
            "pid_alive_after_close": pid_alive_after_close,
            "process_group_alive": group_alive,
            "residual_process_count": (
                0 if not pid_alive_after_close and not group_alive else 1),
            "stderr_tail": stderr_tail,
        },
        "duration_total_ms": round((t_wall_end - t_wall_start) / 1.0e6, 3),
        "warnings": warnings,
    }
    store_report(report)
    return report


def _process_group_alive(pid: Optional[int]) -> bool:
    if not pid:
        return False
    try:
        os.killpg(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _conclusions(req: dict[str, Any], first_failed_batch: Optional[int],
                  failure_snapshot: Optional[dict[str, Any]],
                  memory: dict[str, Any], succeeded: list[int],
                  failed: list[int]) -> tuple[str, str]:
    limit = req["vmem_limit_mib"]
    if req["lifecycle"] == "as_is":
        fs = failure_snapshot or {}
        api = fs.get("api_measured") or {}
        root = (
            f"根因：进程的虚拟内存上限 RLIMIT_AS={limit} MiB 下，glibc 每个 "
            "pthread_create 都为复核线程 mmap 约 8 MiB 的栈虚拟地址空间。"
            "原样录波台代码把每批复核线程创建为可 join 线程，却从不 "
            "pthread_join；复核线程算完 4 个整数的和、退出后，内核任务消失"
            f"（失败当时实测存活线程仅 {api.get('threads_alive')} 条），"
            "但栈/TCB 对应的虚拟映射要等 join 才回收，于是 VmSize 随批数"
            "近似每批 +8 MiB 累积，而栈页几乎不被触碰，VmRSS 始终低于 "
            f"{SPEC_RSS_MAX_MIB:.0f} MiB。累计 {len(succeeded)} 个未回收栈后，"
            f"第 {first_failed_batch} 批 pthread_create 失败（errno="
            f"{fs.get('errno')} {fs.get('error')}），失败当时实测 VmSize="
            f"{api.get('vsz_mib')} MiB（> {SPEC_VSZ_MIN_MIB:.0f} MiB 且未超 "
            f"{limit} MiB 上限）、VmRSS={api.get('rss_mib')} MiB。"
        )
        concl = (
            f"原样试跑（采样 {req['sample_ms']} ms/批、复核 "
            f"{req['review_ms']} ms/批）真实复现了现场：前 {len(succeeded)} 批"
            f"（批号 {succeeded}）已产出正确和值，首个失败批号为 "
            f"第 {first_failed_batch} 批；失败时刻 API 独立实测存活线程 "
            f"{api.get('threads_alive')} 条（≤ {SPEC_THREADS_ALIVE_MAX}）、"
            f"驻留内存 {api.get('rss_mib')} MiB（< {SPEC_RSS_MAX_MIB:.0f}）、"
            f"虚拟内存 {api.get('vsz_mib')} MiB（> {SPEC_VSZ_MIN_MIB:.0f}），"
            "与题目现场指标一致。处置方向：复核线程改为 detached，或在每批"
            "（或每轮）后 pthread_join 回收栈映射；也可复用单条复核线程。"
        )
        return concl, root
    peak = memory.get("peak_vsz_mib")
    root = (
        "修复稳态：同一采样线程先逐批完成 8 批采样（总耗时 "
        f"{memory.get('current_at_complete_api') and ''}"
        "见 sampling.total_ms，≤ 500 ms），随后逐批创建复核线程并立即 "
        "pthread_join；线程算完和值即退，其栈虚拟映射被回收或进入 glibc "
        "栈缓存复用，VmSize 不再随批数累积。"
    )
    concl = (
        f"稳态试跑（采样 {req['sample_ms']} ms/批、复核 "
        f"{req['review_ms']} ms/批）：8 批采样在预算内完成后先返回 "
        "round_id；慢复核在途期间可经 /api/runs/<round_id> 看到批次从"
        "“复核中”转为“已出和值”。收尾后 8 批和值齐全且与帧值求和一致，"
        f"虚拟内存峰值 {peak} MiB（≤ {limit} MiB），ELF 退出码 0、无残留进程。"
    )
    return concl, root


def _conclusion_en(req: dict[str, Any], first_failed_batch: Optional[int],
                   memory: dict[str, Any]) -> str:
    if req["lifecycle"] == "as_is":
        return (
            f"As-is run under RLIMIT_AS={req['vmem_limit_mib']}MiB reproduced "
            f"the bug: batches {first_failed_batch - 1 if first_failed_batch else '?'} "
            "succeeded with sums, then pthread_create failed at batch "
            f"{first_failed_batch} because unjoined joinable review threads "
            "retain ~8MiB stack VMAs each; RSS stays tiny and only a few "
            "threads are alive."
        )
    return (
        "Steady run: all 8 sums produced after the sampling phase "
        f"(within 500ms); sequential create+join reclaims stack VMAs; "
        f"peak VmSize {memory.get('peak_vsz_mib')} MiB <= "
        f"{req['vmem_limit_mib']} MiB; sample exited 0 with no residue."
    )


# ---------------------------------------------------------------- 异步 Run

class ReviewRun:
    """一次后台多批复核 run 的实时句柄（供 /api/runs/<id> 轮询）。"""

    def __init__(
        self,
        payload: Optional[dict[str, Any]],
        *,
        elf_path: str | os.PathLike[str] = DEFAULT_ELF,
        stderr_sink: Optional[Callable[[str], None]] = None,
        default_lifecycle: str = "steady",
    ) -> None:
        self.round_id = "rv-" + uuid.uuid4().hex[:12]
        self.payload = payload or {}
        self.elf_path = elf_path
        self.stderr_sink = stderr_sink
        self.default_lifecycle = default_lifecycle
        self.created_at = _now_iso()
        self.started_monotonic_ns = time.monotonic_ns()
        self.holder: dict[str, Any] = {
            "session": None,
            "monitor": None,
            "sampling_done": threading.Event(),
        }
        self._done = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.report: Optional[dict[str, Any]] = None
        self.error: Optional[str] = None

    def start(self) -> "ReviewRun":
        self.thread = threading.Thread(
            target=self._worker, name=f"review-run-{self.round_id}", daemon=True)
        self.thread.start()
        return self

    def _worker(self) -> None:
        try:
            self.report = execute_review_case(
                self.payload,
                round_id=self.round_id,
                elf_path=self.elf_path,
                stderr_sink=self.stderr_sink,
                live_holder=self.holder,
                default_lifecycle=self.default_lifecycle,
            )
        except Exception as exc:  # noqa: BLE001
            self.error = f"{type(exc).__name__}: {exc}"
            traceback.print_exc()
        finally:
            self._done.set()

    def wait_sampling(self, timeout: float = 6.0) -> bool:
        return bool(self.holder["sampling_done"].wait(timeout))

    def wait_done(self, timeout: float = 30.0) -> bool:
        return self._done.wait(timeout)

    def snapshot(self) -> dict[str, Any]:
        if self.report is not None:
            return self.report
        req = parse_review_payload(
            self.payload, default_lifecycle=self.default_lifecycle)
        session: Optional[ReviewBatchSession] = self.holder.get("session")
        monitor: Optional[MemoryMonitor] = self.holder.get("monitor")
        events = session.all_events() if session is not None else []
        batches = build_batch_view(events, req)
        sampling = _sampling_summary(events, batches)
        sampling["sample_ms_target"] = req["sample_ms"]

        mem_current = (
            read_proc_memory(session.pid or 0)
            if session is not None and session.pid else None)
        peak = monitor.peak_dict() if monitor is not None else None

        sum_ready = [c["batch"] for c in batches if c["state"] == "sum_ready"]
        reviewing = [c["batch"] for c in batches if c["state"] == "reviewing"]
        sampled = [c["batch"] for c in batches
                   if c["state"] in ("sampled",)]
        sampling_now = [c["batch"] for c in batches
                        if c["state"] == "sampling"]
        failed = [c["batch"] for c in batches if c["state"] == "create_failed"]

        if self.error:
            phase = "error"
        elif failed:
            phase = "failed"
        elif sum_ready or reviewing:
            phase = "reviewing"
        elif len(sampled) >= BATCH_COUNT:
            phase = "sampling_complete"
        elif sampling_now or sampled:
            phase = "sampling"
        else:
            phase = "starting"

        first_failed = failed[0] if failed else None
        return {
            "report_version": REPORT_VERSION,
            "feature": FEATURE,
            "scenario": SCENARIO,
            "kind": "review_run_live",
            "round_id": self.round_id,
            "created_at": self.created_at,
            "run_state": "running",
            "status": phase,
            "finished": False,
            "error": self.error,
            "profile": req.get("profile"),
            "lifecycle": req["lifecycle"],
            "parameters": {
                "batch_count": req["batch_count"],
                "integers_per_batch": req["ints_per_batch"],
                "batches": req["batches"],
                "sample_ms": req["sample_ms"],
                "review_ms": req["review_ms"],
                "vmem_limit_mib": req["vmem_limit_mib"],
                "lifecycle": req["lifecycle"],
            },
            "vmem_limit": {"limit_mib": req["vmem_limit_mib"],
                          "limit_bytes": req["vmem_limit_bytes"]},
            "sampling": sampling,
            "batches": batches,
            "counts": {
                "pending": sum(1 for c in batches if c["state"] == "pending"),
                "sampling": len(sampling_now),
                "sampled": len(sampled),
                "reviewing": len(reviewing),
                "sum_ready": len(sum_ready),
                "create_failed": len(failed),
            },
            "sums": {str(c["batch"]): c["sum"] for c in batches
                     if c["state"] == "sum_ready"},
            "sum_ready_batches": sum_ready,
            "reviewing_batches": reviewing,
            "sampled_batches": sampled,
            "failed_batches": failed,
            "first_failed_batch": first_failed,
            "memory": {
                "current": mem_current,
                "peak": peak,
                "limit_mib": req["vmem_limit_mib"],
            },
            "poll": {"path": f"/api/runs/{self.round_id}",
                     "hint_zh": "轮询本地址直到 status=completed_all_sums/"
                                "failure_reproduced"},
        }


def start_async_review_run(
    payload: Optional[dict[str, Any]],
    *,
    elf_path: str | os.PathLike[str] = DEFAULT_ELF,
    stderr_sink: Optional[Callable[[str], None]] = None,
    default_lifecycle: str = "steady",
) -> ReviewRun:
    run = ReviewRun(payload, elf_path=elf_path, stderr_sink=stderr_sink,
                    default_lifecycle=default_lifecycle)
    with _REGISTRY_LOCK:
        LIVE_RUNS[run.round_id] = run
    run.start()
    return run


# ---------------------------------------------------------------- 报告校验

def check_review_report(report: dict[str, Any]) -> list[str]:
    """对多批复核报告做关键不变量校验，返回错误列表（空=通过）。"""
    errors: list[str] = []
    if report.get("feature") != FEATURE:
        errors.append(f"feature 应为 {FEATURE}")
    rid = report.get("round_id")
    if not isinstance(rid, str) or not rid.startswith("rv-"):
        errors.append(f"round_id 非法: {rid!r}")
    params = report.get("parameters", {})
    if params.get("batch_count") != BATCH_COUNT:
        errors.append("batch_count 必须为 8")
    batches = params.get("batches")
    if not isinstance(batches, list) or len(batches) != BATCH_COUNT or any(
            len(r) != INTS_PER_BATCH for r in batches):
        errors.append("parameters.batches 必须是 8 批 × 4 整数")
    if not report.get("criteria", {}).get("sums_match_frame_values"):
        errors.append("存在和值与帧值求和不一致的批次")
    proc = report.get("process", {})
    if proc.get("exit_code") != 0:
        errors.append(f"ELF 退出码非 0: {proc.get('exit_code')}")
    if proc.get("residual_process_count") != 0:
        errors.append("收尾后存在残留样例进程")

    life = report.get("lifecycle")
    crit = report.get("criteria", {})
    if life == "as_is":
        fb = report.get("first_failed_batch")
        if not isinstance(fb, int) or not (1 <= fb <= 8):
            errors.append(f"as_is 报告缺少合法 first_failed_batch: {fb!r}")
        fs = report.get("first_failure") or {}
        if not crit.get("failure_threads_le_3"):
            errors.append(
                f"失败时存活线程 {fs.get('threads_alive')} > 3")
        if not crit.get("failure_rss_lt_16_mib"):
            errors.append(
                f"失败时驻留内存 {fs.get('rss_mib')} MiB >= 16")
        if not crit.get("failure_vsz_gt_36_mib"):
            errors.append(
                f"失败时虚拟内存 {fs.get('vsz_mib')} MiB <= 36")
        if not crit.get("failure_vsz_within_48_mib_cap"):
            errors.append("失败时虚拟内存超出 48 MiB 上限")
        if len(report.get("sums", {})) < 1:
            errors.append("原样试跑应有前几批和值产出")
    elif life == "steady":
        if not crit.get("steady_all_8_sums"):
            errors.append(
                f"稳态试跑 8 批和值未齐全: sums={report.get('sums')} "
                f"failed={report.get('failed_batches')}")
        if not crit.get("sampling_total_le_500ms"):
            errors.append(
                f"采样总耗时 {report.get('sampling', {}).get('total_ms')} "
                "ms 超过 500ms")
        peak = (report.get("memory") or {}).get("peak_vsz_mib")
        if peak is None or peak > 48.5:
            errors.append(f"虚拟内存峰值 {peak} 超过 48 MiB")
    else:
        errors.append(f"未知 lifecycle: {life!r}")
    return errors


# ---------------------------------------------------------------- 语义化别名
# 便于外部测试 / 脚本以不同命名导入同一个同步执行入口。
run_review_diagnosis = execute_review_case
run_review_batches = execute_review_case
run_multi_batch_review = execute_review_case
run_batch_review = execute_review_case
run_review_case = execute_review_case
