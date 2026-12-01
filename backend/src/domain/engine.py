from sqlalchemy import Engine

from .inputs import Payload
from .plans import INDEXES, create, inspect
from .recommendation import select_candidate
from .rolls import expected_rolls, manufacture


def compute(payload: Payload, db: Engine) -> dict:
    rolls = manufacture(payload.roll_count)
    result = []
    with db.begin() as connection:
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
            connection.exec_driver_sql("DROP TEMPORARY TABLE foil_cuts")
    return {"roll_count": len(rolls), "lookups": result}
