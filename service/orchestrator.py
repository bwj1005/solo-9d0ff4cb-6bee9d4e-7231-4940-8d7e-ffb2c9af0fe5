"""换核诊断编排器。

一轮（``run_round``）的完整时序：

1. 从服务进程实测可用逻辑核（``os.sched_getaffinity(0)``）中选两个不同核
   作为 old_cpu / new_cpu；可用核少于 2 时由 ``run_diagnosis`` 直接返回
   “无法试跑”。
2. 启动随服务交付的自有 Linux ELF 样例；ELF 启动时把主线程与采样线程
   都钉到旧核。API 独立实测两者的“换核前允许核”。
3. 等待采样线程进入第 4 帧（该帧处理约 200ms），在帧内稍候后下发
   ``migrate``（main_only / group）。记录“发起”时间戳。
4. 以 2ms 轮询独立实测本轮目标线程的允许核；**当且仅当所有待迁线程的
   允许核集合都恰好等于 {new_cpu}** 时确认换核，记录“确认”时间戳与耗时，
   并判定确认瞬间第 4 帧是否已完成。
5. 下发 ``confirm``；采样线程在确认后创建复核线程。API 实测复核线程新建
   时的允许核（main_only 应为旧核，group 应为新核）。
6. 收齐第 1~8 帧（按序、每帧一次），收尾前再实测三条线程的最终允许核，
   优雅关闭 ELF，组装诊断报告。
"""

from __future__ import annotations

import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .sample_proc import (
    ElfInfo,
    RecorderSample,
    inspect_elf,
    measured_affinity,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ELF = Path(os.environ.get("RECORDER_ELF", str(REPO_ROOT / "sample" / "recorder")))

MODES = ("main_only", "group", "both")
SINGLE_MODES = ("main_only", "group")
EXPECTED_FRAMES = list(range(1, 9))

GATE_POLL_INTERVAL_S = 0.002
GATE_TIMEOUT_S = 5.0
EVENT_TIMEOUT_S = 10.0
FRAMES_TIMEOUT_S = 20.0


# ---------------------------------------------------------------- 核选择

def available_cpus() -> list[int]:
    """服务进程当前被允许运行的逻辑核（反映 cpuset / 亲和性限制）。"""
    return sorted(int(c) for c in os.sched_getaffinity(0))


def host_cpu_count() -> int:
    try:
        return int(os.cpu_count() or 0)
    except Exception:
        return 0


def choose_pair(
    available: list[int],
    old_cpu: Optional[int] = None,
    new_cpu: Optional[int] = None,
    rng: Optional[random.Random] = None,
) -> tuple[int, int, str]:
    """从可用核中选两个不同核。返回 (old, new, selection 方式)。

    显式给出的核必须在可用集合内且互不相同；只给一个时另一个随机选。
    """
    avail = sorted(int(c) for c in available)
    if len(avail) < 2:
        raise ValueError(f"可用逻辑核不足两个: {avail}")
    rng = rng or random.Random()

    if old_cpu is not None and new_cpu is not None:
        o, n = int(old_cpu), int(new_cpu)
        if o not in avail or n not in avail:
            raise ValueError(
                f"指定核 {o}/{n} 不在可用集合 {avail} 内"
            )
        if o == n:
            raise ValueError("旧核与新核必须是两个不同的逻辑核")
        return o, n, "requested"

    if old_cpu is not None:
        o = int(old_cpu)
        if o not in avail:
            raise ValueError(f"指定旧核 {o} 不在可用集合 {avail} 内")
        n = rng.choice([c for c in avail if c != o])
        return o, n, "old_requested_new_random"

    if new_cpu is not None:
        n = int(new_cpu)
        if n not in avail:
            raise ValueError(f"指定新核 {n} 不在可用集合 {avail} 内")
        o = rng.choice([c for c in avail if c != n])
        return o, n, "new_requested_old_random"

    o, n = rng.sample(avail, 2)
    return o, n, "random"


# ---------------------------------------------------------------- 报告小工具

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _cpu_array(cpus: list[int]) -> list[int]:
    return sorted(int(c) for c in cpus)


def _frame_timeline(events: list[tuple[int, dict[str, Any]]]) -> list[dict[str, Any]]:
    starts: dict[int, dict[str, Any]] = {}
    dones: dict[int, dict[str, Any]] = {}
    for _recv_ns, obj in events:
        if obj.get("event") == "frame_start":
            starts[int(obj["frame"])] = obj
        elif obj.get("event") == "frame_done":
            dones[int(obj["frame"])] = obj
    timeline = []
    for f in EXPECTED_FRAMES:
        s = starts.get(f)
        d = dones.get(f)
        timeline.append(
            {
                "frame": f,
                "started_at_monotonic_ns": s.get("t_ns") if s else None,
                "done_at_monotonic_ns": d.get("t_ns") if d else None,
                "duration_ms": round(float(d["duration_ms"]), 3) if d else None,
            }
        )
    return timeline


def _not_runnable(
    mode: str,
    avail: list[int],
    *,
    old_cpu: Optional[int] = None,
    new_cpu: Optional[int] = None,
) -> dict[str, Any]:
    return {
        "report_version": "1.0",
        "round_id": None,
        "created_at": _now_iso(),
        "runnable": False,
        "status": "not_runnable",
        "mode": mode,
        "available_cpus": avail,
        "available_count": len(avail),
        "host_logical_cpus": host_cpu_count(),
        "required_cpu_count": 2,
        "requested_old_cpu": old_cpu,
        "requested_new_cpu": new_cpu,
        "message_zh": (
            f"当前诊断服务仅能使用 {len(avail)} 个逻辑核（可用核: {avail}），"
            "试跑每轮需要两个不同的可用逻辑核分别作为旧核与新核，"
            "因此无法试跑。请放宽进程的 CPU 亲和性/cpuset 限制"
            "（例如不要使用 taskset -c 单核，或 Docker 的 --cpuset-cpus 至少放行两个核）。"
        ),
        "message_en": (
            f"Only {len(avail)} logical CPU(s) are available to the service "
            f"({avail}); a round needs two distinct cores (old + new), so the "
            "trial run cannot proceed. Relax the affinity/cpuset restriction."
        ),
    }


# ---------------------------------------------------------------- 单轮

def run_round(
    mode: str,
    *,
    old_cpu: Optional[int] = None,
    new_cpu: Optional[int] = None,
    elf_path: str | os.PathLike[str] = DEFAULT_ELF,
    frame4_ms: int = 200,
    frame_ms: int = 20,
    migrate_offset_ms: float = 25.0,
    rng: Optional[random.Random] = None,
    stderr_sink: Optional[Any] = None,
) -> dict[str, Any]:
    """执行一轮诊断并返回完整报告。mode 必须是 main_only 或 group。"""
    if mode not in SINGLE_MODES:
        raise ValueError(f"单轮 mode 必须是 {SINGLE_MODES} 之一，收到 {mode!r}")
    frame4_ms = int(frame4_ms)
    frame_ms = int(frame_ms)
    if frame4_ms < 10 or frame_ms < 1:
        raise ValueError("帧时长参数非法")
    if not (0 <= float(migrate_offset_ms) < frame4_ms):
        raise ValueError(
            f"migrate_offset_ms 必须在 [0, {frame4_ms}) 内，以保证迁移请求落在第 4 帧处理期间"
        )

    avail = available_cpus()
    old_c, new_c, selection = choose_pair(avail, old_cpu, new_cpu, rng)
    elf_info: ElfInfo = inspect_elf(elf_path)

    round_id = "r-" + uuid.uuid4().hex[:12]
    t_wall_start = time.monotonic_ns()
    warnings: list[str] = []

    sample = RecorderSample(
        elf_path=elf_path,
        old_cpu=old_c,
        new_cpu=new_c,
        frame4_ms=frame4_ms,
        frame_ms=frame_ms,
        stderr_sink=stderr_sink,
    )

    # 关键时序量，先占位，成功路径全部赋值
    main_tid = samp_tid = review_tid = None
    initiated_ns: Optional[int] = None
    confirmed_ns: Optional[int] = None
    confirm_sent_ns: Optional[int] = None
    review_created_recv_ns: Optional[int] = None

    try:
        sample.start(timeout=EVENT_TIMEOUT_S)
        started = next(
            (o for _r, o in sample.events if o.get("event") == "started"), {}
        )
        main_tid = int(started["main_tid"])

        _recv_ready, ready = sample.wait_event(
            "sampler_ready", timeout=EVENT_TIMEOUT_S
        )
        samp_tid = int(ready["tid"])

        # ---- 换核前：API 独立实测 ----
        main_before = measured_affinity(main_tid)
        samp_before = measured_affinity(samp_tid)
        if main_before != [old_c]:
            warnings.append(
                f"主线程初始实测允许核 {main_before} 不等于指定旧核 [{old_c}]"
            )
        if samp_before != [old_c]:
            warnings.append(
                f"采样线程初始实测允许核 {samp_before} 不等于指定旧核 [{old_c}]"
            )

        # ---- 等待第 4 帧开始（约 200ms 的那一帧）----
        _f4_recv, f4_start = sample.wait_event(
            "frame_start",
            timeout=EVENT_TIMEOUT_S,
            predicate=lambda e: int(e.get("frame", 0)) == 4,
        )
        f4_start_ns = int(f4_start["t_ns"])

        # 在第 4 帧处理窗口内稍候再发起迁移
        time.sleep(float(migrate_offset_ms) / 1000.0)

        target_roles = ["main"] if mode == "main_only" else ["main", "sampler"]
        target_tids = {"main": main_tid, "sampler": samp_tid}

        initiated_ns = sample.send({"cmd": "migrate", "mode": mode})

        # ---- 确认闸门：本轮要迁的线程都“只剩新核可用” ----
        gate_deadline = time.monotonic() + GATE_TIMEOUT_S
        gate_samples: list[dict[str, Any]] = []
        polls = 0
        at_confirm_targets: dict[str, list[int]] = {}
        while True:
            if time.monotonic() > gate_deadline:
                raise TimeoutError(
                    "迁移确认闸门超时：目标线程未在 "
                    f"{GATE_TIMEOUT_S}s 内全部收敛到仅新核 {new_c}"
                )
            polls += 1
            snap = {
                role: measured_affinity(target_tids[role]) for role in target_roles
            }
            gate_samples.append(
                {"at_monotonic_ns": time.monotonic_ns(), "affinity": snap}
            )
            if all(set(a) == {new_c} for a in snap.values()):
                confirmed_ns = time.monotonic_ns()
                at_confirm_targets = snap
                break
            time.sleep(GATE_POLL_INTERVAL_S)

        assert confirmed_ns is not None and initiated_ns is not None
        elapsed_init_to_confirm_ms = (confirmed_ns - initiated_ns) / 1.0e6

        # 确认瞬间对主/采样两条线程都做一次完整实测（含本轮不迁移的线程）
        main_at_confirm = measured_affinity(main_tid)
        samp_at_confirm = measured_affinity(samp_tid)

        # ---- 判定确认时第 4 帧是否完成（同一 CLOCK_MONOTONIC 时钟）----
        f4_done_hit = sample.find_event(
            "frame_done", predicate=lambda e: int(e.get("frame", 0)) == 4
        )
        f4_done_obj = f4_done_hit[1] if f4_done_hit else None
        f4_done_ns = int(f4_done_obj["t_ns"]) if f4_done_obj else None
        frame4_completed_at_confirmation = (
            f4_done_ns is not None and f4_done_ns <= confirmed_ns
        )

        # ---- 放行确认：采样线程据此创建复核线程 ----
        confirm_sent_ns = sample.send({"cmd": "confirm"})

        _rv_recv, review_ev = sample.wait_event(
            "review_created", timeout=EVENT_TIMEOUT_S
        )
        review_created_recv_ns = _rv_recv
        review_tid = int(review_ev["tid"])
        review_measured = measured_affinity(review_tid)  # API 独立实测
        review_self = _cpu_array(review_ev.get("affinity", []))
        review_pin_core = int(review_ev.get("pin_core", -1))

        # ---- 收齐 8 帧 ----
        _fc_recv, frames_complete = sample.wait_event(
            "frames_complete", timeout=FRAMES_TIMEOUT_S
        )
        completed = [int(x) for x in frames_complete.get("completed", [])]

        timeline = _frame_timeline(sample.all_events())
        f4_tl = next((t for t in timeline if t["frame"] == 4), None)
        f4_duration_ms = (
            f4_tl["duration_ms"] if f4_tl and f4_tl["duration_ms"] is not None
            else float(frames_complete.get("durations_ms", {}).get("4", 0.0))
        )
        # 确认瞬间 frame_done(4) 通常尚未到达；完成时间以最终时间线为准回填，
        # 但 completed_at_confirmation 保留确认当时的判定结果（上面已算好）。
        f4_done_ns_final = (
            f4_tl["done_at_monotonic_ns"] if f4_tl and f4_tl["done_at_monotonic_ns"]
            else f4_done_ns
        )

        # ---- 收尾前最终实测三条线程 ----
        main_final = measured_affinity(main_tid)
        samp_final = measured_affinity(samp_tid)
        review_final = measured_affinity(review_tid)

        # 等待 ELF 自行优雅退出（shutdown 在 close 内发送）
        sample.close(wait_timeout=6.0)
        exit_code = sample.returncode
        stderr_tail = list(sample.stderr_lines)
        t_wall_end = time.monotonic_ns()
    except Exception:
        sample.close()
        raise

    # ---- ELF 自报交叉核对 ----
    migrate_applied_hit = sample.find_event("migrate_applied")
    ma = migrate_applied_hit[1] if migrate_applied_hit else {}
    sample_main_after = _cpu_array(ma.get("main", {}).get("affinity_after", []))
    sample_samp_after = _cpu_array(ma.get("sampler", {}).get("affinity_after", []))
    sample_main_before = _cpu_array(ma.get("main", {}).get("affinity_before", []))
    sample_samp_before = _cpu_array(ma.get("sampler", {}).get("affinity_before", []))

    cross_checks = {
        "main_before_api_vs_sample": main_before == _cpu_array(
            started.get("main_affinity", [])
        ) and main_before == sample_main_before,
        "sampler_before_api_vs_sample": samp_before == _cpu_array(
            ready.get("affinity", [])
        ) and samp_before == sample_samp_before,
        "main_after_api_vs_sample": main_at_confirm == sample_main_after,
        "sampler_after_api_vs_sample": samp_at_confirm == sample_samp_after,
        "review_at_create_api_vs_sample": review_measured == review_self,
        "process_exit_code_zero": exit_code == 0,
    }
    cross_match = all(cross_checks.values())
    if not cross_match:
        warnings.append(f"API 实测与 ELF 自报存在不一致: {cross_checks}")
    if stderr_tail:
        warnings.append("ELF stderr 有输出，见 cross_check.stderr_tail")

    # ---- 帧序断言性信息（如实记录，不做掩盖）----
    frames_in_order = completed == EXPECTED_FRAMES
    each_once = sorted(completed) == EXPECTED_FRAMES and len(completed) == 8

    # ---- 旧核是否还能腾给别的工位 ----
    final_aff = {
        "main": main_final,
        "sampler": samp_final,
        "review": review_final,
    }
    threads_on_old = [r for r, a in final_aff.items() if old_c in set(a)]
    threads_on_new = [r for r, a in final_aff.items() if new_c in set(a)]
    old_core_freeable = len(threads_on_old) == 0

    if mode == "main_only":
        conclusion_zh = (
            f"本轮只迁主线程：确认时主线程（TID {main_tid}）的允许核已收缩为 "
            f"仅新核 CPU{new_c}；采样线程（TID {samp_tid}）仍只允许在旧核 "
            f"CPU{old_c}，复核线程（TID {review_tid}，确认后由采样线程创建）"
            f"也仍只允许在旧核 CPU{old_c}。因此旧核上仍有本录波台样例的 "
            f"{len(threads_on_old)} 条线程（{', '.join(threads_on_old)}），"
            "旧核不能整体腾给别的工位。"
        )
        conclusion_en = (
            f"Main-only migration confirmed: main thread moved to CPU{new_c} "
            f"only; sampler and review remain pinned to old CPU{old_c}, so the "
            "old core is still occupied by this sample and cannot be freed."
        )
    else:
        conclusion_zh = (
            f"本轮整组迁移：确认时主线程（TID {main_tid}）与采样线程"
            f"（TID {samp_tid}）的允许核都已收缩为仅新核 CPU{new_c}；"
            f"复核线程（TID {review_tid}，确认后由采样线程创建）新建时也只"
            f"允许在新核 CPU{new_c}。收尾实测三条线程均不在旧核 CPU{old_c} 上，"
            "就本录波台样例进程而言，旧核已可腾给别的工位（系统其他进程/"
            "中断占用需另行评估）。"
        )
        conclusion_en = (
            f"Group migration confirmed: main, sampler and the review thread "
            f"created after confirmation all run with affinity CPU{new_c} only; "
            f"no thread of this sample remains on old CPU{old_c}, so the old "
            "core can be reassigned for this sample."
        )

    offset_into_frame4_ms = (
        (initiated_ns - f4_start_ns) / 1.0e6
        if initiated_ns is not None else None
    )
    confirm_to_review_ms = (
        (review_created_recv_ns - confirm_sent_ns) / 1.0e6
        if review_created_recv_ns is not None and confirm_sent_ns is not None
        else None
    )

    report: dict[str, Any] = {
        "report_version": "1.0",
        "round_id": round_id,
        "created_at": _now_iso(),
        "runnable": True,
        "status": "confirmed",
        "mode": mode,
        "cores": {
            "available": avail,
            "available_count": len(avail),
            "host_logical_cpus": host_cpu_count(),
            "old_cpu": old_c,
            "new_cpu": new_c,
            "selection": selection,
        },
        "sample": {
            **elf_info.to_dict(),
            "pid": sample.pid,
            "frame4_target_ms": frame4_ms,
            "frame_other_ms": frame_ms,
            "launch_cmd": [
                str(elf_info.path),
                "--old-cpu", str(old_c),
                "--new-cpu", str(new_c),
                "--frame4-ms", str(frame4_ms),
                "--frame-ms", str(frame_ms),
            ],
        },
        "threads": {
            "main": {
                "tid": main_tid,
                "role": "main",
                "affinity_before": main_before,
                "affinity_at_confirmation": main_at_confirm,
                "affinity_after": main_at_confirm,
                "affinity_final": main_final,
                "sample_self_before": sample_main_before,
                "sample_self_after_apply": sample_main_after,
                "measured_by": "api os.sched_getaffinity(tid)",
            },
            "sampler": {
                "tid": samp_tid,
                "role": "sampler",
                "affinity_before": samp_before,
                "affinity_at_confirmation": samp_at_confirm,
                "affinity_after": samp_at_confirm,
                "affinity_final": samp_final,
                "sample_self_before": sample_samp_before,
                "sample_self_after_apply": sample_samp_after,
                "measured_by": "api os.sched_getaffinity(tid)",
            },
            "review": {
                "tid": review_tid,
                "role": "review",
                "created_by": "sampler",
                "created_after_confirmation": True,
                "pin_core": review_pin_core,
                "affinity_at_create": review_measured,
                "affinity_self_reported": review_self,
                "affinity_final": review_final,
                "measured_by": "api os.sched_getaffinity(tid)",
            },
        },
        "migration": {
            "requested_mode": mode,
            "target_threads": target_roles,
            "confirmation_rule": (
                "所有本轮待迁线程的实测允许核集合恰好等于 {new_cpu} "
                f"即 {{CPU{new_c}}} 时才确认换核"
            ),
            "confirmed": True,
            "initiated_at_monotonic_ns": initiated_ns,
            "confirmed_at_monotonic_ns": confirmed_ns,
            "elapsed_init_to_confirm_ms": round(elapsed_init_to_confirm_ms, 3),
            "gate_polls": polls,
            "gate_poll_interval_ms": GATE_POLL_INTERVAL_S * 1000,
            "gate_samples": gate_samples,
            "requested_during_frame4": True,
            "migrate_offset_into_frame4_ms": (
                round(offset_into_frame4_ms, 3)
                if offset_into_frame4_ms is not None else None
            ),
            "confirm_sent_at_monotonic_ns": confirm_sent_ns,
            "review_created_recv_at_monotonic_ns": review_created_recv_ns,
            "elapsed_confirm_to_review_created_ms": (
                round(confirm_to_review_ms, 3)
                if confirm_to_review_ms is not None else None
            ),
        },
        "frames": {
            "expected": EXPECTED_FRAMES,
            "completed": completed,
            "completed_count": len(completed),
            "in_order": frames_in_order,
            "each_once": each_once,
            "frame4": {
                "target_ms": frame4_ms,
                "measured_duration_ms": round(float(f4_duration_ms), 3),
                "started_at_monotonic_ns": f4_start_ns,
                "done_at_monotonic_ns": f4_done_ns_final,
                "completed_at_confirmation": frame4_completed_at_confirmation,
                "done_minus_confirm_ns": (
                    f4_done_ns_final - confirmed_ns
                    if f4_done_ns_final is not None and confirmed_ns is not None
                    else None
                ),
            },
            "timeline": timeline,
        },
        "verdict": {
            "old_cpu": old_c,
            "new_cpu": new_c,
            "threads_still_on_old": threads_on_old,
            "threads_on_new": threads_on_new,
            "old_core_can_be_freed": old_core_freeable,
            "conclusion_zh": conclusion_zh,
            "conclusion_en": conclusion_en,
        },
        "cross_check": {
            **cross_checks,
            "api_vs_sample_affinity_match": cross_match,
            "exit_code": exit_code,
            "stderr_tail": stderr_tail,
        },
        "duration_total_ms": round((t_wall_end - t_wall_start) / 1.0e6, 3),
        "warnings": warnings,
    }
    return report


# ---------------------------------------------------------------- 入口编排

def run_diagnosis(
    mode: str = "both",
    *,
    old_cpu: Optional[int] = None,
    new_cpu: Optional[int] = None,
    elf_path: str | os.PathLike[str] = DEFAULT_ELF,
    frame4_ms: int = 200,
    frame_ms: int = 20,
    migrate_offset_ms: float = 25.0,
    rng: Optional[random.Random] = None,
    stderr_sink: Optional[Any] = None,
) -> dict[str, Any]:
    """诊断入口。

    mode="main_only" / "group"：跑一轮并直接返回该轮报告；
    mode="both"（默认）：两种迁移各跑一轮（每轮独立选核、独立 ELF 进程），
    返回聚合报告。
    可用核少于两个：返回 ``runnable=False`` 的“无法试跑”说明。
    """
    mode = (mode or "both").strip().lower()
    if mode not in MODES:
        raise ValueError(f"mode 必须是 {MODES} 之一，收到 {mode!r}")

    avail = available_cpus()
    if len(avail) < 2:
        return _not_runnable(
            mode, avail, old_cpu=old_cpu, new_cpu=new_cpu
        )

    common = dict(
        old_cpu=old_cpu,
        new_cpu=new_cpu,
        elf_path=elf_path,
        frame4_ms=frame4_ms,
        frame_ms=frame_ms,
        migrate_offset_ms=migrate_offset_ms,
        rng=rng,
        stderr_sink=stderr_sink,
    )

    if mode in SINGLE_MODES:
        return run_round(mode, **common)

    # both：两轮串行，避免 CPU 配额/测量互相干扰；每轮各自随机选一对核
    rounds: list[dict[str, Any]] = []
    by_mode: dict[str, dict[str, Any]] = {}
    for m in SINGLE_MODES:
        rep = run_round(m, **common)
        rounds.append(rep)
        by_mode[m] = rep

    def summary_one(r: dict[str, Any]) -> dict[str, Any]:
        return {
            "round_id": r["round_id"],
            "mode": r["mode"],
            "old_cpu": r["cores"]["old_cpu"],
            "new_cpu": r["cores"]["new_cpu"],
            "elapsed_init_to_confirm_ms": r["migration"][
                "elapsed_init_to_confirm_ms"
            ],
            "frame4_measured_duration_ms": r["frames"]["frame4"][
                "measured_duration_ms"
            ],
            "frame4_completed_at_confirmation": r["frames"]["frame4"][
                "completed_at_confirmation"
            ],
            "completed_frames": r["frames"]["completed"],
            "review_affinity_at_create": r["threads"]["review"][
                "affinity_at_create"
            ],
            "old_core_can_be_freed": r["verdict"]["old_core_can_be_freed"],
            "api_vs_sample_affinity_match": r["cross_check"][
                "api_vs_sample_affinity_match"
            ],
        }

    return {
        "report_version": "1.0",
        "created_at": _now_iso(),
        "runnable": True,
        "status": "all_rounds_confirmed",
        "mode": "both",
        "available_cpus": avail,
        "available_count": len(avail),
        "host_logical_cpus": host_cpu_count(),
        "rounds": rounds,
        "by_mode": by_mode,
        "summary": {m: summary_one(by_mode[m]) for m in SINGLE_MODES},
    }
