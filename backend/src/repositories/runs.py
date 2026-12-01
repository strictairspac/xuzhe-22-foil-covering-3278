from sqlalchemy import and_, or_, select

from src.constants import Action, LEASE_MS, MAX_ATTEMPTS, Status
from src.database import engine
from src.encoding import checksum, new_id, now_ms
from src.models import inputs, results, runs
from src.repositories import slots
from src.repositories.audit import record


public = [column for column in runs.c if column.name not in {"claim", "lease_at_ms"}]

TIMEOUT_MESSAGE = "试跑超过一分钟，已在宽限期内终止查询；该批次不产出索引建议。"


def enqueue(batch_id: str, actor: str):
    row = {
        "id": new_id(), "input_id": batch_id, "actor": actor,
        "status": Status.QUEUED, "attempts": 0, "created_at_ms": now_ms(),
    }
    with engine.begin() as connection:
        connection.execute(runs.insert().values(**row))
        record(connection, actor, Action.QUEUE, row["id"])
    return row


def claim_next():
    """在一个事务内完成“抢名额 → 认领批次 → 绑定占用”。

    名额满时返回 None，排队批次保持 QUEUED，全程不占数据库连接。
    加锁顺序固定为 slot → run：先 FOR UPDATE 锁固定名额行（串行点，
    只产生记录锁、无间隙锁/插入锁），有名额后再读并锁最早的可认领批次，
    因此并发认领既不会超过名额上限，也不会拿到同一个批次。
    """
    with engine.begin() as connection:
        now = now_ms()
        # 第一步：锁定名额行作为串行点；名额满则立即返回。
        slots.lock_slot_rows(connection, now)
        slot_no = slots.first_free_slot_no(connection)
        if slot_no is None:
            return None
        # 第二步：在名额锁保护下读取并锁定最早的可认领批次。
        claimable = or_(
            runs.c.status == Status.QUEUED,
            and_(runs.c.status == Status.RUNNING, runs.c.lease_at_ms <= now),
        )
        row = connection.execute(
            select(runs).where(claimable).order_by(runs.c.created_at_ms, runs.c.id)
            .limit(1).with_for_update()
        ).mappings().first()
        if row is None:
            return None
        if row["attempts"] >= MAX_ATTEMPTS:
            connection.execute(runs.update().where(runs.c.id == row["id"]).values(
                status=Status.FAILED, finished_at_ms=now, claim=None, lease_at_ms=None,
                error="Execution lease expired repeatedly",
            ))
            record(connection, row["actor"], Action.COMPLETE, row["id"])
            return None
        # 第三步：把名额绑定到该批次。
        slots.bind_slot(connection, slot_no, row["id"], now)
        claim = new_id()
        connection.execute(runs.update().where(runs.c.id == row["id"]).values(
            status=Status.RUNNING, attempts=row["attempts"] + 1, claim=claim, lease_at_ms=now + LEASE_MS,
        ))
        payload = connection.execute(select(inputs.c.payload).where(inputs.c.id == row["input_id"])).scalar_one()
        return row["id"], claim, row["actor"], payload


def finish(run_id: str, claim: str, actor: str, evidence=None, error=None, timed_out=False) -> bool:
    with engine.begin() as connection:
        # 先锁固定名额行，再锁批次行，与 claim_next 保持同一加锁顺序（slot → run），杜绝死锁。
        slots.lock_slot_rows(connection, now_ms())
        if timed_out:
            status, run_error = Status.TIMED_OUT, TIMEOUT_MESSAGE
        elif error:
            status, run_error = Status.FAILED, error
        else:
            status, run_error = Status.SUCCEEDED, None
        statement = runs.update().where(
            runs.c.id == run_id, runs.c.claim == claim, runs.c.status == Status.RUNNING,
        ).values(
            status=status, finished_at_ms=now_ms(),
            claim=None, lease_at_ms=None, error=run_error,
        )
        if connection.execute(statement).rowcount != 1:
            return False
        # 终结即腾出名额。
        slots.release(connection, run_id)
        # 超时批次不给索引建议：只落状态，不写证据。
        if status == Status.SUCCEEDED:
            connection.execute(results.insert().values(
                run_id=run_id, checksum=checksum(evidence), evidence=evidence,
            ))
        record(connection, actor, Action.COMPLETE, run_id)
        return True


def get_run(run_id: str):
    query = select(*public, results.c.evidence, results.c.checksum).select_from(
        runs.outerjoin(results, runs.c.id == results.c.run_id)
    ).where(runs.c.id == run_id)
    with engine.connect() as connection:
        row = connection.execute(query).mappings().first()
        return dict(row) if row else None


def list_runs(limit: int, offset: int):
    results_query = select(*public).order_by(runs.c.created_at_ms.desc(), runs.c.id.desc())
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(results_query.limit(limit).offset(offset)).mappings()]
