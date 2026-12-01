"""执行服务：成功、排队不占连接、超时无建议、崩溃恢复。"""
import threading
import time

from sqlalchemy import func, select

from src.constants import Status
from src.database import engine
from src.models import results, runs, slot_holders
from src.repositories.runs import claim_next, enqueue, get_run
from src.repositories import slots
from src.services import execution
from src.services.guard import guard


def _held() -> int:
    with engine.connect() as connection:
        return connection.execute(
            select(func.count()).select_from(slot_holders).where(slot_holders.c.run_id.is_not(None))
        ).scalar_one()


def _enqueue(make_input, actor="operator@demo.local"):
    batch_id = make_input(actor=actor)["id"]
    return enqueue(batch_id, actor)


def test_successful_trial_writes_evidence_and_releases_slot(make_input):
    row = _enqueue(make_input)
    assert get_run(row["id"])["status"] == Status.QUEUED

    assert execution.execute_once() is True

    finished = get_run(row["id"])
    assert finished["status"] == Status.SUCCEEDED
    assert finished["error"] is None
    assert finished["finished_at_ms"] > finished["created_at_ms"]
    evidence = finished["evidence"]
    assert evidence["roll_count"] == 2400
    assert {item["code"] for item in evidence["lookups"]} == {"F-A", "F-B"}
    for item in evidence["lookups"]:
        assert item["recommendation"]["name"] in {"idx_lookup", "idx_cover", "idx_width_order"}
    assert _held() == 0


def test_queued_batches_hold_no_connection_when_slots_full(make_input, monkeypatch):
    rows = [_enqueue(make_input) for _ in range(4)]
    entered = threading.Event()
    release_block = threading.Event()

    real_compute = execution.compute

    def blocking_compute(payload, run_id, db):
        entered.set()
        assert release_block.wait(timeout=5)
        return real_compute(payload, run_id, db)

    monkeypatch.setattr(execution, "compute", blocking_compute)
    guard.start()

    workers = [threading.Thread(target=execution.execute_once) for _ in range(2)]
    for worker in workers:
        worker.start()
    # 两个批次各自完成认领（含名额登记）后进入阻塞的 compute。
    deadline = time.monotonic() + 5
    while _held() < 2 and time.monotonic() < deadline:
        time.sleep(0.02)
    assert _held() == 2

    # 名额满：排队中的批次不会被认领，也不占名额。
    assert execution.execute_once() is False
    statuses = [get_run(row["id"])["status"] for row in rows]
    assert statuses.count(Status.RUNNING) == 2
    assert statuses.count(Status.QUEUED) == 2
    assert _held() == 2

    release_block.set()
    for worker in workers:
        worker.join(timeout=10)

    # 腾出名额后，排队批次照常跑完。
    assert execution.execute_once() is True
    assert execution.execute_once() is True
    assert execution.execute_once() is False  # 队列已空
    final = [get_run(row["id"])["status"] for row in rows]
    assert final == [Status.SUCCEEDED] * 4
    assert _held() == 0


def test_timed_out_trial_gets_status_but_no_advice(make_input, monkeypatch):
    row = _enqueue(make_input)
    guard.start()

    def slow_compute(payload, run_id, db):
        # 模拟该批试跑的查询持续超过一分钟（测试中把截止时间压缩为 400ms）。
        from sqlalchemy import text

        with db.connect() as connection:
            guard.register(run_id, connection, timeout_ms=400)
            try:
                connection.execute(text("SELECT SLEEP(3)"))
            finally:
                guard.unregister(run_id)
        return {}

    monkeypatch.setattr(execution, "compute", slow_compute)

    started = time.monotonic()
    assert execution.execute_once() is True
    elapsed = time.monotonic() - started

    finished = get_run(row["id"])
    assert finished["status"] == Status.TIMED_OUT
    assert finished["error"]
    # 超时批次不给索引建议：没有证据行。
    with engine.connect() as connection:
        assert connection.execute(
            select(results).where(results.c.run_id == row["id"])
        ).first() is None
    assert finished["evidence"] is None
    assert _held() == 0
    # 400ms 截止 + 10 秒宽限上限。
    assert elapsed < 10.5


def test_crash_restart_resumes_queued_batches_within_cap(make_input, monkeypatch):
    # 模拟崩溃现场：一个批次 RUNNING 且租约未过期（占 1 个名额），后面三个排队。
    running_row = _enqueue(make_input)
    queued_rows = [_enqueue(make_input) for _ in range(3)]
    running_id = claim_next()[0]
    assert running_id == running_row["id"]
    assert _held() == 1

    # 重启：台账仍记录有效在跑批次，上限继续生效。
    assert slots.reconcile() == 1

    # 用一个占住名额不释放的在跑批次，把第二个名额也占满。
    block = threading.Event()
    real_compute = execution.compute

    def holding_compute(payload, run_id, db):
        assert block.wait(timeout=15)
        return real_compute(payload, run_id, db)

    monkeypatch.setattr(execution, "compute", holding_compute)
    guard.start()
    holder_thread = threading.Thread(target=execution.execute_once)
    holder_thread.start()
    deadline = time.monotonic() + 5
    while _held() < 2 and time.monotonic() < deadline:
        time.sleep(0.02)
    assert _held() == 2

    # 两个名额都被占住（孤儿 + 持名额的在跑批次）：其余排队批次无法被认领，不占连接。
    assert execution.execute_once() is False
    assert get_run(queued_rows[0]["id"])["status"] == Status.RUNNING  # 被在跑线程认领
    assert get_run(queued_rows[1]["id"])["status"] == Status.QUEUED
    assert get_run(queued_rows[2]["id"])["status"] == Status.QUEUED

    # 孤儿批次租约过期：reconcile 回收其名额，但在跑批次仍占一个，上限不被突破。
    with engine.begin() as connection:
        connection.execute(runs.update().where(runs.c.id == running_id).values(lease_at_ms=0))
    assert slots.reconcile() == 1
    assert _held() == 1  # 只剩在跑批次的台账行，孤儿行已清理
    block.set()
    holder_thread.join(timeout=10)
    monkeypatch.undo()

    # queued[0] 已由在跑线程跑完。
    assert get_run(queued_rows[0]["id"])["status"] == Status.SUCCEEDED
    # 恢复后按 FIFO 认领：最早入队的孤儿批次（租约已过期）先被重跑，再跑剩余排队批次。
    assert execution.execute_once() is True
    assert get_run(running_id)["status"] == Status.SUCCEEDED
    for index in (1, 2):
        assert execution.execute_once() is True
        assert get_run(queued_rows[index]["id"])["status"] == Status.SUCCEEDED
    assert execution.execute_once() is False
    assert _held() == 0


def test_business_failure_does_not_hang_slot(make_input, monkeypatch):
    row = _enqueue(make_input)
    calls = {"n": 0}
    real_compute = execution.compute

    def broken_then_real(payload, run_id, db):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        return real_compute(payload, run_id, db)

    monkeypatch.setattr(execution, "compute", broken_then_real)
    assert execution.execute_once() is True

    finished = get_run(row["id"])
    assert finished["status"] == Status.FAILED
    assert finished["error"]
    assert _held() == 0
    # 失败释放名额后，后续批次照常进入。
    other = _enqueue(make_input)
    assert execution.execute_once() is True
    assert get_run(other["id"])["status"] == Status.SUCCEEDED
