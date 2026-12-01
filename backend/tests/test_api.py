"""接口层：登记照常写入、已登记可查、排队与超时状态区分、超时无导出。"""
from src.constants import Status
from src.repositories.runs import get_run
from src.services import execution
from src.services.guard import guard


BATCH_BODY = {
    "label": "交班验证",
    "data": {
        "roll_count": 2400,
        "lookups": [
            {"code": "F-A", "machine": 1, "grade": 1,
             "tick_from": 12, "tick_through": 48, "take": 5},
        ],
    },
}


def test_registration_still_writes_and_is_queryable(client, auth_headers):
    headers = auth_headers("operator@demo.local")
    response = client.post("/api/batches", json=BATCH_BODY, headers=headers)
    assert response.status_code == 201, response.text
    batch_id = response.json()["id"]

    listing = client.get("/api/batches", headers=headers)
    assert listing.status_code == 200
    assert any(item["id"] == batch_id for item in listing.json()["items"])

    detail = client.get(f"/api/batches/{batch_id}", headers=headers)
    assert detail.status_code == 200
    assert detail.json()["payload"]["roll_count"] == 2400


def test_run_creation_returns_queued_and_completes(client, auth_headers):
    headers = auth_headers("operator@demo.local")
    batch_id = client.post("/api/batches", json=BATCH_BODY, headers=headers).json()["id"]

    created = client.post("/api/runs", json={"input_id": batch_id}, headers=headers)
    assert created.status_code == 202
    run = created.json()
    assert run["status"] == Status.QUEUED
    assert client.get(f"/api/runs/{run['id']}", headers=headers).json()["finished_at_ms"] is None

    guard.start()
    assert execution.execute_once() is True

    detail = client.get(f"/api/runs/{run['id']}", headers=headers).json()
    assert detail["status"] == Status.SUCCEEDED
    assert detail["evidence"]["lookups"][0]["recommendation"]["name"]

    export = client.get(f"/api/runs/{run['id']}/export", headers=headers)
    assert export.status_code == 200
    assert "recommendation" in export.text


def test_queued_vs_timed_out_are_distinct_statuses(client, auth_headers, monkeypatch):
    headers = auth_headers("operator@demo.local")

    # 先入队将超时的批次，保证它被先认领；另一个批次保持排队作对照。
    slow_batch = client.post("/api/batches", json=BATCH_BODY, headers=headers).json()["id"]
    slow_run = client.post("/api/runs", json={"input_id": slow_batch}, headers=headers).json()
    queued_batch = client.post("/api/batches", json=BATCH_BODY, headers=headers).json()["id"]
    queued_run = client.post("/api/runs", json={"input_id": queued_batch}, headers=headers).json()
    # 尚未开跑：接口明确给出排队状态。
    assert client.get(f"/api/runs/{queued_run['id']}", headers=headers).json()["status"] == Status.QUEUED
    guard.start()

    def slow_compute(payload, run_id, db):
        from sqlalchemy import text

        with db.connect() as connection:
            guard.register(run_id, connection, timeout_ms=400)
            try:
                connection.execute(text("SELECT SLEEP(3)"))
            finally:
                guard.unregister(run_id)
        return {}

    monkeypatch.setattr(execution, "compute", slow_compute)
    execution.execute_once()

    detail = client.get(f"/api/runs/{slow_run['id']}", headers=headers).json()
    # 排队与超时是两种可区分的状态。
    assert detail["status"] == Status.TIMED_OUT
    assert detail["status"] != Status.QUEUED
    assert detail["evidence"] is None

    # 超时批次不给索引建议：导出被拒绝。
    export = client.get(f"/api/runs/{slow_run['id']}/export", headers=headers)
    assert export.status_code == 409

    listing = client.get("/api/runs", headers=headers).json()["items"]
    by_id = {item["id"]: item["status"] for item in listing}
    assert by_id[slow_run["id"]] == Status.TIMED_OUT
    assert by_id[queued_run["id"]] == Status.QUEUED


def test_viewer_cannot_register_batches(client, auth_headers):
    headers = auth_headers("viewer@demo.local")
    response = client.post("/api/batches", json=BATCH_BODY, headers=headers)
    assert response.status_code == 403


def test_unknown_input_run_returns_404(client, auth_headers):
    headers = auth_headers("operator@demo.local")
    response = client.post(
        "/api/runs", json={"input_id": "00000000-0000-0000-0000-000000000000"}, headers=headers,
    )
    assert response.status_code == 404
