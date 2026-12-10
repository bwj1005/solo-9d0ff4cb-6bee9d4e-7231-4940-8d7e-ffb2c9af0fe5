"""多批复核诊断编排的兼容入口。

核心实现位于 :mod:`service.review`；本模块仅 re-export，便于不同调用方
（CLI / 测试 / 外部脚本）以 ``service.review_runner`` 名义导入。
"""

from .review import (  # noqa: F401
    BATCH_COUNT,
    DEFAULT_VMEM_LIMIT_MIB,
    FEATURE,
    LIFECYCLE_ALIASES,
    PROFILES,
    ReviewRequestError,
    ReviewRun,
    ReviewBatchSession,
    ReviewProtocolError,
    check_review_report,
    execute_review_case,
    get_record,
    list_run_summaries,
    parse_review_payload,
    read_proc_memory,
    start_async_review_run,
)
from .review import (  # noqa: F401
    execute_review_case as run_review_batches,
)
from .review import (  # noqa: F401
    execute_review_case as run_review_diagnosis,
)

__all__ = [
    "BATCH_COUNT",
    "DEFAULT_VMEM_LIMIT_MIB",
    "FEATURE",
    "LIFECYCLE_ALIASES",
    "PROFILES",
    "ReviewRequestError",
    "ReviewRun",
    "ReviewBatchSession",
    "ReviewProtocolError",
    "check_review_report",
    "execute_review_case",
    "get_record",
    "list_run_summaries",
    "parse_review_payload",
    "read_proc_memory",
    "run_review_batches",
    "run_review_diagnosis",
    "start_async_review_run",
]
