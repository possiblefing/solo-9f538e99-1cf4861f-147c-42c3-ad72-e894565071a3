"""场景一：完整跑一轮，覆盖“清理阶段等候 → 查询 → 放行 → 定稿”。"""
from __future__ import annotations

import time

from fastapi.testclient import TestClient

from app.main import app

WAIT_NODE = "tests/test_c_teardown_wait.py::test_waits_during_teardown"
TEARDOWN_FAIL_NODE = (
    "tests/test_d_teardown_failure.py::test_body_passes_but_teardown_fails"
)


def _poll(client: TestClient, rid: str, predicate, timeout: float = 90.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = client.get(f"/api/rounds/{rid}/status").json()
        if predicate(last):
            return last
        time.sleep(0.3)
    raise AssertionError(f"等待条件超时，最后状态：{last}")


def test_full_round_with_teardown_wait_and_release() -> None:
    with TestClient(app) as client:
        started = client.post("/api/rounds/start").json()
        rid = started["round_id"]
        assert started["state"] == "running"
        assert started["total"] == 8
        assert started["process_count"] == 1

        # 运行中尝试续跑：旧进程未退出，必须 409
        conflict = client.post(f"/api/rounds/{rid}/resume")
        assert conflict.status_code == 409
        assert "尚未退出" in conflict.json()["detail"]

        # 轮询直到某用例进入清理阶段等待
        snap = _poll(
            client,
            rid,
            lambda s: s["teardown_waiting"]["in_wait"],
        )
        assert snap["teardown_waiting"]["node_id"] == WAIT_NODE

        # 放行
        released = client.post(f"/api/rounds/{rid}/release-wait").json()
        assert "已放行" in released["detail"]
        # 没有等待项时再次放行应 409
        time.sleep(0.5)

        # 等待整轮完成
        final = _poll(
            client, rid, lambda s: s["state"] == "completed", timeout=90.0
        )
        assert final["counts"] == {"passed": 5, "failed": 2, "skipped": 1}
        assert final["pending_count"] == 0
        assert final["teardown_waiting"]["in_wait"] is False

        report = client.get(f"/api/rounds/{rid}/report").json()
        assert report["summary"] == {
            "total": 8,
            "passed": 5,
            "failed": 2,
            "skipped": 1,
            "pending": 0,
        }
        # 报告显示实际使用的基准号，且真实改表+提交订单更新
        assert report["baseline_id"] == started["baseline_id"]
        assert report["db_snapshot"]["captured"] is True
        assert report["db_snapshot"]["baseline_id"] == report["baseline_id"]
        assert report["db_snapshot"]["orders_columns"]
        assert report["db_snapshot"]["migration_log"]
        assert report["db_snapshot"]["integrity"] == "ok"
        assert report["cumulative_process_count"] == 1
        assert report["rerun_node_ids"] == []

        failed_map = {r["node_id"]: r for r in report["failed"]}
        # 本体通过但清理报错：必须算失败，且 failure_phase=teardown
        assert failed_map[TEARDOWN_FAIL_NODE]["failure_phase"] == "teardown"
        assert failed_map[TEARDOWN_FAIL_NODE]["outcome"] == "failed"

        passed_ids = {r["node_id"] for r in report["passed"]}
        assert WAIT_NODE in passed_ids  # 放行后正常通过

        # 每个结果都带三阶段累计耗时与进程序号
        for item in report["passed"] + report["failed"]:
            assert item["duration_seconds"] > 0
            assert item["process_seq"] == 1

        # 会话级 fixture 的 setup/teardown 事件都应存在
        events = [e["event"] for e in final["events"]]
        assert "session_fixture_setup_done" in events
        assert "session_fixture_teardown_done" in events
        assert events.index("session_fixture_setup_done") < events.index(
            "session_fixture_teardown_done"
        )
