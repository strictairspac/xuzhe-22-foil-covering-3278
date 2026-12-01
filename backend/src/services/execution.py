import logging

from src.database import engine
from src.domain.engine import compute
from src.domain.inputs import Payload
from src.encoding import canonical
from src.repositories.runs import claim_next, finish
from src.services.guard import guard


logger = logging.getLogger(__name__)


def execute_once() -> bool:
    """推进一个批次。

    返回 True 表示有名额且本轮消费了一个批次（成功、失败或超时）；
    返回 False 表示名额已满或暂无可认领批次，排队批次继续等待、不占连接。
    """
    claimed = claim_next()
    if claimed is None:
        return False
    run_id, claim, actor, payload = claimed
    try:
        evidence = compute(Payload.model_validate(payload), run_id, engine)
        canonical(evidence)
    except Exception:
        # 看门狗 KILL QUERY 后驱动抛错；按注册表标记区分超时与普通失败。
        if guard.was_timed_out(run_id):
            logger.warning("Run %s query was killed after trial timeout", run_id)
            if not finish(run_id, claim, actor, timed_out=True):
                logger.warning("Ignoring timeout result for expired claim on %s", run_id)
        else:
            logger.exception("Domain calculation failed for run %s", run_id)
            if not finish(run_id, claim, actor, error="Business calculation failed. See worker logs."):
                logger.warning("Ignoring failure result for expired claim on %s", run_id)
    else:
        if not finish(run_id, claim, actor, evidence=evidence):
            logger.warning("Ignoring result for expired claim on %s", run_id)
    return True
