"""看门狗：注册、超时 KILL QUERY、宽限期关停。"""
import threading
import time

from sqlalchemy import text

from src.database import engine
from src.services.guard import TrialGuard


def test_register_and_unregister_lifecycle():
    guard = TrialGuard()
    with engine.connect() as connection:
        guard.register("run-a", connection)
        assert guard.active_count() == 1
        assert guard.was_timed_out("run-a") is False
        guard.unregister("run-a")
        assert guard.active_count() == 0
        assert guard.was_timed_out("run-a") is False


def test_watchdog_kills_query_within_grace_period():
    # 1.2 秒截止、100 毫秒巡检；慢查询 SLEEP 5 必须在截止后很快被杀掉。
    guard = TrialGuard(tick_ms=100)
    guard.start()
    killed = threading.Event()

    def slow_trial():
        with engine.connect() as connection:
            guard.register("run-slow", connection, timeout_ms=1200)
            try:
                connection.execute(text("SELECT SLEEP(5)"))
            except Exception:
                killed.set()
            finally:
                guard.unregister("run-slow")

    worker = threading.Thread(target=slow_trial)
    started = time.monotonic()
    worker.start()
    assert killed.wait(timeout=4), "看门狗未在合理时间内终止超时查询"
    elapsed = time.monotonic() - started
    worker.join(timeout=2)
    guard.stop()
    # 截止 1.2s + 10s 宽限要求；实测应远低于该上限。
    assert elapsed < 11.2


def test_stop_kills_running_query_during_shutdown():
    guard = TrialGuard(tick_ms=100)
    guard.start()
    killed = threading.Event()

    def slow_trial():
        with engine.connect() as connection:
            # 截止时间取短，模拟关停时已逼近/超过截止时间的在跑查询。
            guard.register("run-stop", connection, timeout_ms=300)
            try:
                connection.execute(text("SELECT SLEEP(5)"))
            except Exception:
                killed.set()
            finally:
                guard.unregister("run-stop")

    worker = threading.Thread(target=slow_trial)
    worker.start()
    time.sleep(0.3)
    guard.stop()  # 关停时按宽限期截止时间立刻终止在跑查询
    assert killed.wait(timeout=3)
    worker.join(timeout=2)


def test_fast_trial_is_never_killed():
    guard = TrialGuard(tick_ms=100)
    guard.start()
    try:
        with engine.connect() as connection:
            guard.register("run-fast", connection, timeout_ms=2000)
            value = connection.execute(text("SELECT 42")).scalar_one()
            assert value == 42
            guard.unregister("run-fast")
        assert guard.was_timed_out("run-fast") is False
    finally:
        guard.stop()
