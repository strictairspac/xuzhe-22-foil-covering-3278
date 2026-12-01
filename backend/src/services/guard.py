"""试跑看门狗。

每批试跑持有一条独立的数据库连接；看门狗按 60 秒截止时间巡检，
超时即在宽限期内对该连接执行 KILL QUERY，让工作线程的查询报错退出并腾出名额。
注册表只在进程内保存，崩溃重启后的恢复由 slots.reconcile 与租约机制负责。
"""
import logging
import threading

from src.constants import KILL_GRACE_MS, TRIAL_TIMEOUT_MS, WATCHDOG_TICK_MS
from src.database import engine
from src.encoding import now_ms


logger = logging.getLogger(__name__)


def _connection_id(connection) -> int:
    raw = connection.connection.dbapi_connection
    return int(raw.thread_id())


class TrialGuard:
    def __init__(self, tick_ms: int | None = None):
        # 截止时间在 register 时读取常量，便于按环境压缩超时做测试。
        self._tick_ms = WATCHDOG_TICK_MS if tick_ms is None else tick_ms
        self._lock = threading.Lock()
        # run_id -> {"connection_id": int, "deadline_ms": int, "timed_out": bool}
        self._trials: dict[str, dict] = {}
        # 已摘除但确实超时的批次，保留到下次同 ID 注册，供异常处理判定。
        self._timed_out: set[str] = set()
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None

    def register(self, run_id: str, connection, timeout_ms: int | None = None) -> None:
        timeout = TRIAL_TIMEOUT_MS if timeout_ms is None else timeout_ms
        entry = {
            "connection_id": _connection_id(connection),
            "deadline_ms": now_ms() + timeout,
            "timed_out": False,
        }
        with self._lock:
            self._timed_out.discard(run_id)
            self._trials[run_id] = entry

    def unregister(self, run_id: str) -> None:
        with self._lock:
            entry = self._trials.pop(run_id, None)
            if entry and entry["timed_out"]:
                self._timed_out.add(run_id)

    def was_timed_out(self, run_id: str) -> bool:
        with self._lock:
            if run_id in self._timed_out:
                return True
            entry = self._trials.get(run_id)
            return bool(entry and entry["timed_out"])

    def _kill_due_locked(self, now: int) -> None:
        # 持锁完成 KILL：保证目标连接在被摘除、归还连接池之前就已收到终止指令。
        for run_id, entry in list(self._trials.items()):
            if entry["timed_out"] or entry["deadline_ms"] > now:
                continue
            entry["timed_out"] = True
            connection_id = entry["connection_id"]
            try:
                with engine.connect() as killer:
                    killer.exec_driver_sql(f"KILL QUERY {connection_id}")
            except Exception:
                logger.exception("Failed to kill query %s for timed-out run %s", connection_id, run_id)
            else:
                logger.warning(
                    "Run %s exceeded trial deadline; query on connection %s killed", run_id, connection_id,
                )

    def _watchdog(self) -> None:
        while not self._stopping.wait(self._tick_ms / 1000):
            try:
                with self._lock:
                    # 始终按真实截止时间杀查询；关停宽限期由 stop() 兜底。
                    self._kill_due_locked(now_ms())
            except Exception:
                logger.exception("Watchdog sweep failed")

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stopping.clear()
        self._thread = threading.Thread(target=self._watchdog, name="trial-watchdog", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stopping.set()
        with self._lock:
            # 关停时按宽限期截止时间终止仍在跑的查询，确保腾出名额。
            self._kill_due_locked(now_ms() + KILL_GRACE_MS)
            # 清空注册表与超时标记，保证重启/下一轮调度不携带旧状态。
            self._trials.clear()
            self._timed_out.clear()
        if self._thread is not None:
            self._thread.join(timeout=1)
            self._thread = None

    def active_count(self) -> int:
        with self._lock:
            return len(self._trials)


guard = TrialGuard()
