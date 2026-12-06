"""场景五：备库失败要说明原因、测试不启动、续跑请求可重试。"""
from __future__ import annotations

import time

from fastapi.testclient import TestClient

from app.main import app, baselines


def _wait_round(client: TestClient, rid: str, timeout: float = 120.0) -> dict:
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        last = client.get(f"/api/rounds/{rid}/status").json()
        if last["teardown_waiting"]["in_wait"]:
            client.post(f"/api/rounds/{rid}/release-wait")
        if last["state"] in {"completed", "aborted", "provision_failed"}:
            return last
        time.sleep(0.2)
    raise AssertionError(f"轮次 {rid} 等待超时：{last}")


def test_provision_failure_explains_and_resume_retries() -> None:
    with TestClient(app) as client:
        baseline = client.post(
            "/api/baselines",
            json={
                "orders": [
                    {"order_id": "PF-1", "initial_status": "paid"},
                    {"order_id": "PF-2", "initial_status": "pending"},
                    {"order_id": "PF-3", "initial_status": "shipped"},
                ],
                "name": "备库失败",
            },
        ).json()
        template = baselines.template_file(baseline["baseline_id"])
        original = template.with_name("orders.db.hidden")
        template.rename(original)  # 制造模板不可用

        started = client.post("/api/rounds/start")
        assert started.status_code == 201
        body = started.json()
        rid = body["round_id"]
        assert body["state"] == "provision_failed"
        # 测试未启动
        assert body["process_count"] == 0
        assert body["last_process"] == {} or not body["last_process"].get("pid")
        # 说明原因
        reason = body["provision"]["reason"]
        assert "备库失败" in reason
        assert baseline["baseline_id"] in reason
        assert "基准模板不存在" in reason

        status = client.get(f"/api/rounds/{rid}/status").json()
        assert status["state"] == "provision_failed"
        assert status["counts"] == {"passed": 0, "failed": 0, "skipped": 0}
        assert status["pending_count"] == status["total"]
        events = [e["event"] for e in status["events"]]
        assert "provision_failed" in events
        assert "process_started" not in events

        # 续跑请求：备库仍失败，返回 409 且原因可读，不启动测试
        retry = client.post(f"/api/rounds/{rid}/resume")
        assert retry.status_code == 409
        assert "备库失败" in retry.json()["detail"]
        status = client.get(f"/api/rounds/{rid}/status").json()
        assert status["state"] == "provision_failed"
        assert status["process_count"] == 0

        # 修复模板后重试续跑：成功启动，且仍用原基准
        original.rename(template)
        retry = client.post(f"/api/rounds/{rid}/resume")
        assert retry.status_code == 200
        resumed = retry.json()
        assert resumed["state"] == "running"
        assert resumed["process_count"] == 1
        assert resumed["baseline_id"] == baseline["baseline_id"]
        assert resumed["provision"]["status"] == "ready"

        final = _wait_round(client, rid)
        assert final["state"] == "completed"
        assert final["counts"] == {"passed": 5, "failed": 2, "skipped": 1}

        report = client.get(f"/api/rounds/{rid}/report").json()
        # 累计真实启动进程只算成功那次；失败尝试单独记录
        assert report["cumulative_process_count"] == 1
        assert report["attempted_process_count"] == 1
        assert report["db_snapshot"]["captured"] is True
        assert set(
            r["order_id"] for r in report["db_snapshot"]["orders"]
        ) == {"PF-1", "PF-2", "PF-3"}
        # 两次失败尝试（首次启动 + 首次重试）都只记录原因，未启动进程；
        # 修复后第三次尝试成功，累计真实进程只算 1 次
        assert [p["status"] for p in report["provisions"]] == [
            "failed", "failed", "ready"
        ]
        assert all(
            "备库失败" in p["reason"]
            for p in report["provisions"] if p["status"] == "failed"
        )
        assert report["baseline_id"] == baseline["baseline_id"]
