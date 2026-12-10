#!/usr/bin/env python3
"""多批复核诊断 CLI：在 48 MiB 虚拟内存上限下用随仓 ELF 实跑 8 批 × 4 整数。

用法:
  python3 -m service.review_cli --profile as_is
      原样试跑：10ms 采样 / 5ms 复核，复现首个建不出复核线程的批号与实测值
  python3 -m service.review_cli --profile steady
      稳态试跑：30ms 采样 / 150ms 复核，8 批和值齐全、峰值 ≤48MiB
  python3 -m service.review_cli --sample-ms 10 --review-ms 5 --lifecycle as_is \
      [--vmem-limit-mib 48] [--batches-json '[[...],...]'] [--elf PATH] [--quiet]

退出码:
  0  试跑完成且该 profile 的题目判定全部成立
  1  运行失败或契约校验未通过
  2  请求参数非法
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Optional

from .orchestrator import DEFAULT_ELF
from .review import (
    PROFILES,
    ReviewRequestError,
    check_review_report,
    execute_review_case,
)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="录波台多批复核诊断 CLI（48MiB 虚拟内存上限实跑 ELF）")
    parser.add_argument("--profile", choices=sorted(PROFILES.keys()),
                        default=None,
                        help="as_is=原样 10/5 复现失败；steady=稳态 30/150")
    parser.add_argument("--lifecycle", choices=("as_is", "steady"),
                        default=None, help="线程生命周期/修复策略")
    parser.add_argument("--sample-ms", type=int, default=None)
    parser.add_argument("--review-ms", type=int, default=None)
    parser.add_argument("--vmem-limit-mib", type=int, default=48)
    parser.add_argument("--batches-json", default=None,
                        help="8 批 × 4 整数的 JSON，如 "
                             "'[[1,2,3,4],...]'；缺省用内置确定性帧值")
    parser.add_argument("--elf", type=Path, default=DEFAULT_ELF)
    parser.add_argument("--quiet", action="store_true",
                        help="只输出 JSON，不输出校验信息到 stderr")
    args = parser.parse_args(argv)

    payload: dict[str, Any] = {
        "vmem_limit_mib": args.vmem_limit_mib,
    }
    if args.profile:
        payload["profile"] = args.profile
    if args.lifecycle:
        payload["lifecycle"] = args.lifecycle
    if args.sample_ms is not None:
        payload["sample_ms"] = args.sample_ms
    if args.review_ms is not None:
        payload["review_ms"] = args.review_ms
    if args.batches_json:
        try:
            payload["batches"] = json.loads(args.batches_json)
        except json.JSONDecodeError as exc:
            print(f"--batches-json 不是合法 JSON: {exc}", file=sys.stderr)
            return 2

    # CLI 默认走题目两个标准 trial：未显式指定时按 --profile 或 as_is
    default_lc = args.lifecycle or (args.profile or "as_is")
    try:
        report = execute_review_case(
            payload,
            elf_path=args.elf,
            default_lifecycle=default_lc,
            stderr_sink=(lambda line: print(f"[elf] {line}", file=sys.stderr,
                                             flush=True))
            if not args.quiet else None,
        )
    except ReviewRequestError as exc:
        print(f"参数错误: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001
        print(f"复核诊断运行失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(report, ensure_ascii=False, indent=2))

    errors = check_review_report(report)
    if errors:
        print("\n[review-cli] 契约校验失败:", file=sys.stderr)
        for e in errors:
            print(f"  - {e}", file=sys.stderr)
        return 1
    if not args.quiet:
        if report["lifecycle"] == "as_is":
            fs = report["first_failure"]
            api = fs["api_measured"]
            print(
                f"[review-cli] OK: as_is 首个失败批号={report['first_failed_batch']} "
                f"失败实测 threads={api['threads_alive']} "
                f"rss={api['rss_mib']}MiB vsz={api['vsz_mib']}MiB "
                f"前 {len(report['sums'])} 批和值={report['sums']}",
                file=sys.stderr, flush=True)
        else:
            print(
                f"[review-cli] OK: steady 8 批和值齐全 "
                f"sampling={report['sampling']['total_ms']}ms "
                f"peak_vsz={report['memory']['peak_vsz_mib']}MiB "
                f"exit={report['process']['exit_code']}",
                file=sys.stderr, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
