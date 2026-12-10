"""多批（batch）复核诊断的兼容入口，核心实现见 :mod:`service.review`。"""

from .review import (  # noqa: F401
    BATCH_COUNT,
    FEATURE,
    ReviewRun,
    check_review_report,
    execute_review_case,
    parse_review_payload,
    start_async_review_run,
)
from .review import execute_review_case as run_review_batches  # noqa: F401
from .review import execute_review_case as run_review_diagnosis  # noqa: F401

__all__ = [
    "BATCH_COUNT",
    "FEATURE",
    "ReviewRun",
    "check_review_report",
    "execute_review_case",
    "parse_review_payload",
    "run_review_batches",
    "run_review_diagnosis",
    "start_async_review_run",
]
