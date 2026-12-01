import logging
import signal
import threading
from concurrent.futures import ThreadPoolExecutor

from src.constants import MAX_CONCURRENT_RUNS
from src.database import cache, worker_key
from src.repositories.slots import reconcile
from src.services.execution import execute_once
from src.services.guard import guard


logger = logging.getLogger(__name__)


def main():
    stopping = threading.Event()

    def stop(_signal, _frame):
        stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    # 崩溃重启：清理失效的名额台账行；排队批次随后自动恢复开跑，上限仍由数据库守住。
    try:
        held = reconcile()
        logger.info("Slot ledger reconciled: %s/%s slots in flight", held, MAX_CONCURRENT_RUNS)
    except Exception:
        logger.exception("Slot reconciliation unavailable; continuing with stored ledger")

    guard.start()

    def heartbeat():
        while not stopping.is_set():
            try:
                cache.set(worker_key, "online", ex=12)
            except Exception:
                logger.exception("Heartbeat unavailable")
            stopping.wait(2)

    thread = threading.Thread(target=heartbeat, daemon=True)
    thread.start()

    # 最多 MAX_CONCURRENT_RUNS 个批次同时试跑；名额满时任务不被认领，排队不占数据库连接。
    executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT_RUNS, thread_name_prefix="trial")
    in_flight = 0
    state_lock = threading.Lock()
    wake = threading.Event()

    def schedule_locked() -> None:
        nonlocal in_flight
        while not stopping.is_set() and in_flight < MAX_CONCURRENT_RUNS:

            def run_trial() -> None:
                nonlocal in_flight
                try:
                    execute_once()
                except Exception:
                    logger.exception("Retrying execution loop after service error")
                finally:
                    with state_lock:
                        in_flight -= 1
                    # 名额或工作线程腾出来了，立刻尝试补位。
                    wake.set()

            executor.submit(run_trial)
            in_flight += 1

    try:
        while not stopping.is_set():
            with state_lock:
                schedule_locked()
            # 任务完成会唤醒；无任务时按固定节拍轮询新批次。
            wake.wait(timeout=0.35)
            wake.clear()
    finally:
        stopping.set()
        # 通知看门狗终止仍在跑的查询，保证关停时也在宽限期内腾出名额。
        guard.stop()
        executor.shutdown(wait=True, cancel_futures=True)
        thread.join(timeout=3)
        try:
            cache.delete(worker_key)
        except Exception:
            logger.exception("Heartbeat will expire automatically")


if __name__ == "__main__":
    main()
