#!/usr/bin/env python3
"""校验诊断报告 JSON（单轮报告或 mode=both 聚合报告均可）。

用法:
  python3 scripts/check_report.py /tmp/report.json
  curl -s ... | python3 scripts/check_report.py -
退出码 0 表示全部关键契约成立，否则打印错误并返回 1。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.cli import check_report  # noqa: E402


def main(argv: list[str]) -> int:
    source = argv[1] if len(argv) > 1 else "-"
    if source == "-":
        report = json.load(sys.stdin)
        label = "<stdin>"
    else:
        report = json.loads(Path(source).read_text(encoding="utf-8"))
        label = source

    errors = check_report(report)
    if errors:
        print(f"FAIL: {label}")
        for e in errors:
            print(f"  - {e}")
        return 1

    if report.get("mode") == "both":
        print(f"PASS: {label} — both 聚合 {len(report.get('rounds', []))} 轮")
        for mode, s in report.get("summary", {}).items():
            print(
                f"  [{mode}] old=CPU{s['old_cpu']} new=CPU{s['new_cpu']} "
                f"init->confirm={s['elapsed_init_to_confirm_ms']}ms "
                f"frame4_done_at_confirm={s['frame4_completed_at_confirmation']} "
                f"review_aff={s['review_affinity_at_create']} "
                f"old_freeable={s['old_core_can_be_freed']}"
            )
    elif report.get("runnable") is False:
        print(f"PASS: {label} — 正确报告无法试跑: {report.get('status')}")
        print(f"  {report.get('message_zh', '')}")
    else:
        r = report
        print(
            f"PASS: {label} — round={r.get('round_id')} mode={r.get('mode')} "
            f"old=CPU{r['cores']['old_cpu']} new=CPU{r['cores']['new_cpu']} "
            f"init->confirm={r['migration']['elapsed_init_to_confirm_ms']}ms "
            f"frames={r['frames']['completed']} "
            f"frame4_done_at_confirm={r['frames']['frame4']['completed_at_confirmation']} "
            f"review_aff={r['threads']['review']['affinity_at_create']} "
            f"old_freeable={r['verdict']['old_core_can_be_freed']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
