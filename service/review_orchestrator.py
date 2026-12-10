"""多批复核诊断编排模块的兼容入口。

核心实现位于 :mod:`service.review`；本模块以 ``review_orchestrator`` 命名
再导出常用入口，方便既有测试/脚本按编排模块名导入。
"""

from .review import (  # noqa: F401
    BATCH_COUNT,
    DEFAULT_VMEM_LIMIT_MIB,
    FEATURE,
    LIFECYCLE_ALIASES,
    PROFILES,
    REVIEW_REPORTS,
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
from .review import (  # noqa: F401
    execute_review_case as run_multi_batch_review,
)

__all__ = [
    "BATCH_COUNT",
    "DEFAULT_VMEM_LIMIT_MIB",
    "FEATURE",
    "LIFECYCLE_ALIASES",
    "PROFILES",
    "REVIEW_REPORTS",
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
    "run_multi_batch_review",
    "start_async_review_run",
]
