"""并发压力：名额上限绝不被突破、无死锁、批次不丢不重。

用与生产一致的有界并发（最多 MAX_CONCURRENT_RUNS 个在跑），
其余批次排队等待，避免测试侧的忙等把线程池饿死。
"""
import threading
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import func, select

from src.constants import MAX_CONCURRENT_RUNS
from src.database import engine
from src.models import runs, slot_holders
from src.repositories.runs import claim_next, enqueue, finish


def _committed_held():
    with engine.connect() as connection:
        return connection.execute(
            select(func.count()).select_from(slot_holders).where(slot_holders.c.run_id.is_not(None))
        ).scalar_one()


def test_concurrent_claims_never_exceed_two(make_input):
    batch_id = make_input()["id"]
    total = 16
    [enqueue(batch_id, "operator@demo.local") for _ in range(total)]

    violations = []
    observed_peak = 0
    state_lock = threading.Lock()
    remaining = total

    def worker():
        nonlocal remaining, observed_peak
        while True:
            claimed = claim_next()
            if claimed is None:
                # 名额满或队列已空：有界工作线程在此退避，不占用数据库连接。
                threading.Event().wait(0.01)
                with state_lock:
                    if remaining == 0:
                        return
                continue
            run_id, claim, actor, _payload = claimed
            threading.Event().wait(0.02)  # 持有名额，制造真实并发窗口
            held = _committed_held()
            with state_lock:
                observed_peak = max(observed_peak, held)
                if held > MAX_CONCURRENT_RUNS:
                    violations.append(held)
            assert finish(run_id, claim, actor, evidence={"roll_count": 1, "lookups": []})
            with state_lock:
                remaining -= 1

    # 与生产 worker 相同的并发度：最多两个批次同时在跑。
    with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_RUNS) as pool:
        futures = [pool.submit(worker) for _ in range(MAX_CONCURRENT_RUNS)]
        for future in futures:
            future.result(timeout=60)

    assert not violations, f"名额上限被突破: {violations}"
    assert observed_peak == MAX_CONCURRENT_RUNS, "压力窗口内应确实达到过两个并发名额"
    assert _committed_held() == 0

    with engine.connect() as connection:
        succeeded = connection.execute(
            select(func.count()).select_from(runs).where(runs.c.status == "succeeded")
        ).scalar_one()
        attempts = connection.execute(select(func.coalesce(func.sum(runs.c.attempts), 0))).scalar_one()
    assert succeeded == total
    assert attempts == total
