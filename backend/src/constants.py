from enum import StrEnum


class Role(StrEnum):
    ADMIN = "admin"
    OPERATOR = "operator"
    VIEWER = "viewer"


class Status(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"


class Action(StrEnum):
    NEW_INPUT = "input.created"
    QUEUE = "run.queued"
    COMPLETE = "run.finished"


WRITERS = frozenset({Role.ADMIN, Role.OPERATOR})
LEASE_MS = 75_000
MAX_ATTEMPTS = 3
# 各班组并发试跑总共最多占两条数据库连接，排队时不占。
MAX_CONCURRENT_RUNS = 2
# 每批开跑后最多试一分钟。
TRIAL_TIMEOUT_MS = 60_000
# 超时后十秒内停掉该批的查询并腾出名额。
KILL_GRACE_MS = 10_000
WATCHDOG_TICK_MS = 200
