"""并发试跑名额台账。

固定 MAX_CONCURRENT_RUNS 个名额行（slot_no 1..N）在建表后预置，永久存在：

- 空闲名额 run_id 为空；占用名额 run_id 指向某个运行中批次。
- 认领时按 slot_no 顺序 SELECT ... FOR UPDATE 锁定固定名额行，行级 X 锁
  把并发认领串行化；只锁固定行、无间隙锁/插入锁，因此不会形成死锁。
- 排队批次拿不到名额，也不持有任何数据库连接或锁。

崩溃恢复：进程启动时把“对应批次已终结或租约已过期”的占用名额清空。
"""
from sqlalchemy import func, select

from src.constants import MAX_CONCURRENT_RUNS, Status
from src.database import engine
from src.encoding import now_ms
from src.models import runs, slot_holders


def seed_slots(connection) -> None:
    """建表/迁移后预置固定名额行（已存在则跳过）。"""
    existing = connection.execute(select(func.count()).select_from(slot_holders)).scalar_one()
    if existing == 0:
        connection.execute(
            slot_holders.insert(),
            [{"slot_no": slot_no, "run_id": None, "claimed_at_ms": None}
             for slot_no in range(1, MAX_CONCURRENT_RUNS + 1)],
        )


def _reap_stale(connection, now: int) -> None:
    """释放对应批次已终结或租约已过期的名额（崩溃残留）。调用方持名额行锁。"""
    stale = connection.execute(
        select(slot_holders.c.slot_no).join(
            runs, runs.c.id == slot_holders.c.run_id
        ).where(
            slot_holders.c.run_id.is_not(None),
            (runs.c.status != Status.RUNNING) | (runs.c.lease_at_ms <= now),
        )
    ).scalars().all()
    if stale:
        connection.execute(
            slot_holders.update().where(slot_holders.c.slot_no.in_(stale)).values(
                run_id=None, claimed_at_ms=None,
            )
        )


def _lock_and_reap(connection, now: int) -> None:
    """锁定全部固定名额行并清理失效占用（崩溃残留）。"""
    seed_slots(connection)
    connection.execute(
        select(slot_holders.c.slot_no).order_by(slot_holders.c.slot_no).with_for_update()
    ).all()
    _reap_stale(connection, now)


def lock_slot_rows(connection, now: int) -> None:
    """锁定全部固定名额行并清理失效占用，作为认领流程的串行点。"""
    _lock_and_reap(connection, now)


def first_free_slot_no(connection) -> int | None:
    """调用方已持有名额行锁：返回最小空闲名额序号，名额满返回 None。

    同样使用 FOR UPDATE，确保读取的是加锁后的最新已提交版本，
    而非事务早期快照，避免并发事务都选中同一个名额。
    """
    return connection.execute(
        select(slot_holders.c.slot_no).where(slot_holders.c.run_id.is_(None))
        .order_by(slot_holders.c.slot_no).limit(1).with_for_update()
    ).scalar_one_or_none()


def bind_slot(connection, slot_no: int, run_id: str, now: int) -> None:
    """把指定名额绑定到具体批次。"""
    connection.execute(
        slot_holders.update().where(slot_holders.c.slot_no == slot_no).values(
            run_id=run_id, claimed_at_ms=now,
        )
    )


def release(connection, run_id: str) -> None:
    """释放指定批次占用的名额。调用方（finish）已先经 lock_slot_rows 持有名额行锁，
    因此这里直接更新即可，加锁顺序与认领流程一致（slot → run），不会死锁。
    """
    connection.execute(
        slot_holders.update().where(slot_holders.c.run_id == run_id).values(
            run_id=None, claimed_at_ms=None,
        )
    )


def held_count(connection) -> int:
    return connection.execute(
        select(func.count()).select_from(slot_holders).where(slot_holders.c.run_id.is_not(None))
    ).scalar_one()


def reconcile() -> int:
    """进程启动时清理崩溃残留的占用名额，返回当前仍有效占用的名额数。"""
    with engine.begin() as connection:
        now = now_ms()
        _lock_and_reap(connection, now)
        return held_count(connection)
