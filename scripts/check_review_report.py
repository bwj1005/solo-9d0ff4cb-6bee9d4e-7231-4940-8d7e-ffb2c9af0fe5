#!/usr/bin/env python3
"""校验多批复核诊断报告 JSON（service.review 产出）。

用法:
  python3 scripts/check_review_report.py /tmp/review_as_is.json
  curl -s .../api/review-diagnose -d '{"sample_ms":10,"review_ms":5}' \
      | python3 scripts/check_review_report.py -
退出码 0 表示题目契约（按报告 lifecycle 区分）全部成立。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from service.review import check_review_report  # noqa: E402


def main(argv: list[str]) -> int:
    source = argv[1] if len(argv) > 1 else "-"
    if source == "-":
        report = json.load(sys.stdin)
        label = "<stdin>"
    else:
        report = json.loads(Path(source).read_text(encoding="utf-8"))
        label = source

    errors = check_review_report(report)
    if errors:
        print(f"FAIL: {label}")
        for e in errors:
            print(f"  - {e}")
        return 1

    lc = report.get("lifecycle")
    if lc == "as_is":
        api = (report.get("first_failure") or {}).get("api_measured") or {}
        print(
            f"PASS: {label} — as_is round={report.get('round_id')} "
            f"first_failed_batch={report.get('first_failed_batch')} "
            f"sums={report.get('sums')}")
        print(
            f"  失败实测: threads={api.get('threads_alive')} (<=3) "
            f"rss={api.get('rss_mib')} MiB (<16) "
            f"vsz={api.get('vsz_mib')} MiB (>36, <=48)")
    else:
        print(
            f"PASS: {label} — steady round={report.get('round_id')} "
            f"sums={len(report.get('sums', {}))}/8 "
            f"sampling_total={report.get('sampling', {}).get('total_ms')}ms "
            f"(<=500) peak_vsz={report.get('memory', {}).get('peak_vsz_mib')}MiB "
            f"(<=48) exit={report.get('process', {}).get('exit_code')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
