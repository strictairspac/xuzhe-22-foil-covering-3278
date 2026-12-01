"""集成测试夹具：本地 MariaDB + Redis，真实 SQLAlchemy 连接与 KILL QUERY。"""
import os


# 必须在导入应用模块前设置。
os.environ.setdefault("COMPOSE_PROJECT_NAME", "xuzhe-22-foil-covering-test")
os.environ.setdefault("JWT_SECRET", "test-only-signing-secret-0123456789abcdef")
os.environ.setdefault("DEMO_PASSWORD", "TestPass-2026")
os.environ.setdefault("SEED_DEMO", "false")
os.environ.setdefault("DB_DRIVER", "mysql+pymysql")
os.environ.setdefault("DB_NAME", "scenario")
os.environ.setdefault("DB_USER", "scenario")
os.environ.setdefault("DB_PASSWORD", "testpw")
os.environ.setdefault("DB_HOST", "127.0.0.1")
os.environ.setdefault("DB_PORT_URL", "13306")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:16379/1")

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import text  # noqa: E402

from src.database import engine  # noqa: E402
from src.encoding import checksum, new_id, now_ms  # noqa: E402
from src.models import metadata  # noqa: E402
from src.models import audits, inputs, results, runs, slot_holders, users  # noqa: E402
from src.repositories import slots  # noqa: E402
from src.security.passwords import hash_password  # noqa: E402


DEMO_PAYLOAD = {
    "roll_count": 2400,
    "lookups": [
        {"code": "F-A", "machine": 1, "grade": 1, "tick_from": 12, "tick_through": 48, "take": 5},
        {"code": "F-B", "machine": 4, "grade": 3, "tick_from": 30, "tick_through": 90, "take": 4},
    ],
}


@pytest.fixture(scope="session", autouse=True)
def clean_schema():
    metadata.drop_all(engine)
    metadata.create_all(engine)
    yield
    metadata.drop_all(engine)


@pytest.fixture(autouse=True)
def reset_rows(clean_schema):
    with engine.begin() as connection:
        # 名额表先清占用（含外键引用），再清业务表。
        connection.execute(slot_holders.update().values(run_id=None, claimed_at_ms=None))
        for table in (results, runs, audits, inputs, users):
            connection.execute(table.delete())
        # 名额表只保留固定名额行，并重新预置（幂等）。
        connection.execute(slot_holders.delete())
        slots.seed_slots(connection)
        connection.execute(text("DROP TEMPORARY TABLE IF EXISTS foil_cuts"))
    yield
    # 每个用例结束后停掉看门狗，并确认没有遗留的在跑试跑。
    from src.services.guard import guard

    guard.stop()
    assert guard.active_count() == 0


@pytest.fixture
def demo_users():
    rows = [
        {"email": "viewer@demo.local", "role": "viewer"},
        {"email": "operator@demo.local", "role": "operator"},
        {"email": "admin@demo.local", "role": "admin"},
    ]
    with engine.begin() as connection:
        for row in rows:
            connection.execute(users.insert().values(
                email=row["email"], role=row["role"],
                password_hash=hash_password(os.environ["DEMO_PASSWORD"]),
            ))
    return rows


@pytest.fixture
def make_input(demo_users):
    def _make(payload=None, actor="operator@demo.local"):
        payload = payload or DEMO_PAYLOAD
        row = {
            "id": new_id(), "label": "测试批次", "owner": actor,
            "payload": payload, "checksum": checksum(payload),
            "is_demo": False, "created_at_ms": now_ms(),
        }
        with engine.begin() as connection:
            connection.execute(inputs.insert().values(**row))
        return row

    return _make


@pytest.fixture
def client():
    from src.main import app

    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def auth_headers(demo_users, client):
    def make(email: str) -> dict:
        response = client.post("/api/auth/login", json={
            "email": email, "password": os.environ["DEMO_PASSWORD"],
        })
        assert response.status_code == 200, response.text
        return {"Authorization": f"Bearer {response.json()['access_token']}"}

    return make
