from sqlalchemy import Engine

from src.services.guard import guard

from .inputs import Payload
from .plans import INDEXES, create, inspect
from .recommendation import select_candidate
from .rolls import expected_rolls, manufacture


def compute(payload: Payload, run_id: str, db: Engine) -> dict:
    """在一条专用连接上完成整批试跑，连接由看门狗按截止时间守护。"""
    rolls = manufacture(payload.roll_count)
    result = []
    with db.connect() as connection:
        guard.register(run_id, connection)
        transaction = connection.begin()
        try:
            create(connection, rolls)
            try:
                for request in payload.lookups:
                    expected = expected_rolls(rolls, request)
                    plans = []
                    for name in INDEXES:
                        plan, observed = inspect(connection, request, name)
                        if observed != expected:
                            raise ValueError(f"Query {request.code} returned incorrect rows using {name}")
                        plans.append(plan)
                    result.append({
                        "code": request.code, "plans": plans, "recommendation": select_candidate(plans),
                        "rolls": [dict(zip(("cut_tick", "roll_id", "width_mm"), row)) for row in expected],
                    })
            finally:
                try:
                    connection.exec_driver_sql("DROP TEMPORARY TABLE foil_cuts")
                except Exception:
                    # 连接可能已被 KILL QUERY 终止，清理失败不应掩盖原始异常。
                    pass
            transaction.commit()
        except Exception:
            transaction.rollback()
            raise
        finally:
            guard.unregister(run_id)
    return {"roll_count": len(rolls), "lookups": result}
