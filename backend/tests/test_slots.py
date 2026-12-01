"""名额台账：固定名额行、上限、释放与崩溃重建。"""
from sqlalchemy import func, select

from src.constants import MAX_CONCURRENT_RUNS, Status
from src.encoding import new_id, now_ms
from src.models import runs, slot_holders
from src.repositories import slots
from src.repositories.runs import claim_next, enqueue, finish


def _held() -> int:
    with slots.engine.connect() as connection:
        return connection.execute(
            select(func.count()).select_from(slot_holders).where(slot_holders.c.run_id.is_not(None))
        ).scalar_one()


def _total_slot_rows() -> int:
    with slots.engine.connect() as connection:
        return connection.execute(select(func.count()).select_from(slot_holders)).scalar_one()


def _enqueue(make_input, actor="operator@demo.local"):
    batch_id = make_input(actor=actor)["id"]
    return enqueue(batch_id, actor)


def test_fixed_slot_rows_are_seeded():
    assert _total_slot_rows() == MAX_CONCURRENT_RUNS
    assert _held() == 0


def test_claim_occupies_one_slot_and_finish_releases(make_input):
    row = _enqueue(make_input)
    claimed = claim_next()
    assert claimed is not None and claimed[0] == row["id"]
    assert _held() == 1

    assert finish(claimed[0], claimed[1], claimed[2], evidence={"roll_count": 1, "lookups": []})
    assert _held() == 0
    # 名额行本身仍然存在，只是回到空闲。
    assert _total_slot_rows() == MAX_CONCURRENT_RUNS


def test_capacity_enforced_inside_claim_transaction(make_input):
    rows = [_enqueue(make_input) for _ in range(MAX_CONCURRENT_RUNS + 2)]
    claimed_ids = []
    for _ in range(MAX_CONCURRENT_RUNS):
        claimed = claim_next()
        assert claimed is not None
        claimed_ids.append(claimed[0])
    assert _held() == MAX_CONCURRENT_RUNS

    # 名额满：再认领直接返回 None，剩余批次保持排队、不占用名额。
    assert claim_next() is None
    assert _held() == MAX_CONCURRENT_RUNS
    with slots.engine.connect() as connection:
        queued = connection.execute(
            select(func.count()).select_from(runs).where(runs.c.status == Status.QUEUED)
        ).scalar_one()
    assert queued == 2


def test_reconcile_releases_stale_but_keeps_valid_holders(make_input):
    from src.encoding import now_ms

    # 入队并正常认领一个有效在跑批次（占 1 个名额）。
    _enqueue(make_input)
    valid = claim_next()
    assert valid is not None
    valid_id = valid[0]

    # 手工制造一个“崩溃残留”：占用第二个名额的批次已处于终结状态。
    batch_id = make_input()["id"]
    stale_id = new_id()
    now = now_ms()
    with slots.engine.begin() as connection:
        connection.execute(runs.insert().values(
            id=stale_id, input_id=batch_id, actor="operator@demo.local",
            status=Status.TIMED_OUT, attempts=1, created_at_ms=now,
            finished_at_ms=now, lease_at_ms=None,
        ))
        connection.execute(slot_holders.update().where(slot_holders.c.slot_no == 2).values(
            run_id=stale_id, claimed_at_ms=now,
        ))
    assert _held() == 2

    # reconcile 只回收失效名额，保留仍有效在跑的批次。
    held = slots.reconcile()
    assert held == 1
    assert _held() == 1
    with slots.engine.connect() as connection:
        kept_run = connection.execute(
            select(slot_holders.c.run_id).where(slot_holders.c.run_id.is_not(None))
        ).scalar_one()
    assert kept_run == valid_id


def test_repeated_claim_same_run_uses_one_slot(make_input):
    # 租约过期后同一 run 重新认领：只占用一个名额，绝不重复。
    row = _enqueue(make_input)
    first = claim_next()
    run_id = first[0]
    assert _held() == 1

    with slots.engine.begin() as connection:
        connection.execute(runs.update().where(runs.c.id == run_id).values(lease_at_ms=0))

    second = claim_next()
    assert second is not None and second[0] == run_id
    assert _held() == 1
