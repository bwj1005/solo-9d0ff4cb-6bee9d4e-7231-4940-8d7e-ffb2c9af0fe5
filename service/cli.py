"""命令行诊断入口：直接跑一轮或两种模式并输出 JSON 报告。

用法:
  python3 -m service.cli [--mode both|main_only|group]
                         [--old-cpu N] [--new-cpu N]
                         [--frame4-ms 200] [--migrate-offset-ms 25]
                         [--elf path] [--quiet]

退出码:
  0  试跑完成且所有不变量成立
  2  可用核不足两个，无法试跑
  1  运行失败或不变量校验未通过
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Optional

from .orchestrator import DEFAULT_ELF, MODES, run_diagnosis


def check_report(report: dict[str, Any]) -> list[str]:
    """对报告做关键不变量校验，返回错误列表（空列表表示通过）。"""
    errors: list[str] = []
    if not report.get("runnable"):
        return ["报告标记 runnable=false"]

    if report.get("mode") == "both":
        for m in ("main_only", "group"):
            sub = report.get("by_mode", {}).get(m)
            if not sub:
                errors.append(f"both 聚合缺少 {m} 轮报告")
            else:
                errors.extend(f"[{m}] {e}" for e in check_report(sub))
        return errors

    mode = report.get("mode")
    cores = report.get("cores", {})
    old, new = cores.get("old_cpu"), cores.get("new_cpu")
    threads = report.get("threads", {})
    main = threads.get("main", {})
    samp = threads.get("sampler", {})
    rev = threads.get("review", {})
    mig = report.get("migration", {})
    frames = report.get("frames", {})
    f4 = frames.get("frame4", {})
    verdict = report.get("verdict", {})
    cross = report.get("cross_check", {})

    if old is None or new is None or old == new:
        errors.append(f"核选择非法: old={old} new={new}")
    if main.get("affinity_before") != [old]:
        errors.append(f"主线程换核前允许核应为 [{old}]，实际 {main.get('affinity_before')}")
    if samp.get("affinity_before") != [old]:
        errors.append(f"采样线程换核前允许核应为 [{old}]，实际 {samp.get('affinity_before')}")
    if main.get("affinity_after") != [new]:
        errors.append(f"主线程换核后允许核应为 [{new}]，实际 {main.get('affinity_after')}")

    if mode == "main_only":
        if samp.get("affinity_after") != [old]:
            errors.append(
                f"main_only 下采样线程换核后应仍为 [{old}]，实际 {samp.get('affinity_after')}"
            )
        if rev.get("affinity_at_create") != [old]:
            errors.append(
                f"main_only 下复核线程新建时应在 [{old}]，实际 {rev.get('affinity_at_create')}"
            )
        if verdict.get("old_core_can_be_freed") is not False:
            errors.append("main_only 下旧核不应判定为可腾")
    elif mode == "group":
        if samp.get("affinity_after") != [new]:
            errors.append(
                f"group 下采样线程换核后应为 [{new}]，实际 {samp.get('affinity_after')}"
            )
        if rev.get("affinity_at_create") != [new]:
            errors.append(
                f"group 下复核线程新建时应在 [{new}]，实际 {rev.get('affinity_at_create')}"
            )
        if verdict.get("old_core_can_be_freed") is not True:
            errors.append("group 下旧核应判定为可腾")
    else:
        errors.append(f"未知 mode: {mode}")

    if frames.get("completed") != [1, 2, 3, 4, 5, 6, 7, 8]:
        errors.append(f"帧完成序列错误: {frames.get('completed')}")
    if not frames.get("in_order") or not frames.get("each_once"):
        errors.append("帧未按序或非每帧一次")
    if f4.get("completed_at_confirmation") is not False:
        errors.append(
            "确认发生在第 4 帧约 200ms 处理期间的早期，"
            f"frame4_completed_at_confirmation 应为 false，实际 {f4.get('completed_at_confirmation')}"
        )
    dur = f4.get("measured_duration_ms") or 0
    if not (150 <= dur <= 320):
        errors.append(f"第 4 帧实测时长 {dur}ms 偏离约 200ms 过多")
    if not mig.get("confirmed"):
        errors.append("migration.confirmed 应为 true")
    elapsed = mig.get("elapsed_init_to_confirm_ms")
    if not isinstance(elapsed, (int, float)) or not (0 < elapsed < 2000):
        errors.append(f"发起→确认耗时异常: {elapsed}")
    if not rev.get("created_after_confirmation"):
        errors.append("复核线程必须在确认后创建")
    if not cross.get("api_vs_sample_affinity_match"):
        errors.append(f"API 实测与 ELF 自报亲和性不一致: {cross}")
    if cross.get("exit_code") != 0:
        errors.append(f"ELF 退出码非 0: {cross.get('exit_code')}")
    return errors


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="录波台换核诊断 CLI")
    parser.add_argument("--mode", choices=MODES, default="both")
    parser.add_argument("--old-cpu", type=int, default=None)
    parser.add_argument("--new-cpu", type=int, default=None)
    parser.add_argument("--frame4-ms", type=int, default=200)
    parser.add_argument("--frame-ms", type=int, default=20)
    parser.add_argument("--migrate-offset-ms", type=float, default=25.0)
    parser.add_argument("--elf", type=Path, default=DEFAULT_ELF)
    parser.add_argument("--quiet", action="store_true", help="只输出 JSON，不输出校验信息到 stderr")
    args = parser.parse_args(argv)

    report = run_diagnosis(
        mode=args.mode,
        old_cpu=args.old_cpu,
        new_cpu=args.new_cpu,
        elf_path=args.elf,
        frame4_ms=args.frame4_ms,
        frame_ms=args.frame_ms,
        migrate_offset_ms=args.migrate_offset_ms,
        stderr_sink=(lambda line: print(f"[elf] {line}", file=sys.stderr, flush=True))
        if not args.quiet else None,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))

    if not report.get("runnable"):
        print(report.get("message_zh", "无法试跑"), file=sys.stderr)
        return 2

    reports = (
        report.get("rounds", [])
        if report.get("mode") == "both"
        else [report]
    )
    all_errors: list[str] = []
    for r in reports:
        all_errors.extend(check_report(r))
    if all_errors:
        print("\n[CLI] 不变量校验失败:", file=sys.stderr)
        for e in all_errors:
            print(f"  - {e}", file=sys.stderr)
        return 1
    if not args.quiet:
        print(
            f"[CLI] OK: {len(reports)} 轮全部通过不变量校验 "
            f"(mode={args.mode})",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
