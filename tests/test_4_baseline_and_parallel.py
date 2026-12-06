"""场景四：更换样例基准的受理语义与并行隔离。

覆盖：
- 用一批新订单号+初始状态换基准，取得新基准号；
- 轮次受理时快照基准，之后换基准只影响新轮次；
- 两个轮次并行，各自用自己基准复制独立可写库；
- 中止后续跑仍从原基准备库，只补未定案项，报告显示实际基准号。
"""
from __future__ import annotations

import sqlite3
import time

from fastapi.testclient import TestClient

from app import config
from app.main import app


def _wait_round(client: TestClient, rid: str, timeout: float = 120.0) -> dict:
    """轮询到终态，遇清理等待自动放行。"""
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


def _create_baseline(client: TestClient, orders: list[dict], name: str) -> dict:
    resp = client.post(
        "/api/baselines", json={"orders": orders, "name": name}
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


def _orders_snapshot(rows) -> dict[str, str]:
    return {row["order_id"]: row["status"] for row in rows}


def test_baseline_switch_and_parallel_isolation() -> None:
    with TestClient(app) as client:
        b1 = _create_baseline(
            client,
            [
                {"order_id": "ISO-A1", "initial_status": "paid"},
                {"order_id": "ISO-A2", "initial_status": "pending"},
                {"order_id": "ISO-A3", "initial_status": "shipped"},
            ],
            "隔离-A",
        )
        assert b1["activated"] is True
        assert b1["order_count"] == 3
        assert client.get("/api/baselines").json()["active_baseline_id"] == (
            b1["baseline_id"]
        )

        # 两个轮次用不同基准并行（指定基准号，互不影响当前基准）
        b2 = _create_baseline(
            client,
            [{"order_id": "ISO-B1", "initial_status": "cancelled"}],
            "隔离-B",
        )
        r1 = client.post(
            "/api/rounds/start", params={"baseline_id": b1["baseline_id"]}
        ).json()
        r2 = client.post(
            "/api/rounds/start", params={"baseline_id": b2["baseline_id"]}
        ).json()
        assert r1["baseline_id"] == b1["baseline_id"]
        assert r2["baseline_id"] == b2["baseline_id"]

        # 两个轮次同时处于 running，库路径各自独立
        assert r1["state"] == "running" and r2["state"] == "running"
        db1 = r1["provision"]["db_path"]
        db2 = r2["provision"]["db_path"]
        assert db1 != db2

        f1 = _wait_round(client, r1["round_id"])
        f2 = _wait_round(client, r2["round_id"])
        assert f1["state"] == "completed" and f2["state"] == "completed"

        # 两个库都真实存在；模板库保持受理前的初始状态（未被任一进程改写）
        assert (config.DATA_DIR / "rounds" / r1["round_id"] / "orders-1.db").exists()
        assert (config.DATA_DIR / "rounds" / r2["round_id"] / "orders-1.db").exists()
        with sqlite3.connect(
            config.DATA_DIR / "baselines" / b1["baseline_id"] / "orders.db"
        ) as conn:
            statuses = dict(
                conn.execute("SELECT order_id, status FROM orders").fetchall()
            )
        assert statuses == {
            "ISO-A1": "paid", "ISO-A2": "pending", "ISO-A3": "shipped"
        }

        rep1 = client.get(f"/api/rounds/{r1['round_id']}/report").json()
        rep2 = client.get(f"/api/rounds/{r2['round_id']}/report").json()
        assert rep1["baseline_id"] == b1["baseline_id"]
        assert rep2["baseline_id"] == b2["baseline_id"]
        assert rep1["db_snapshot"]["baseline_id"] == b1["baseline_id"]
        assert rep2["db_snapshot"]["baseline_id"] == b2["baseline_id"]
        # r1 的库里只有 A 批次，r2 只有 B 批次——证明模板互不污染
        assert set(_orders_snapshot(rep1["db_snapshot"]["orders"])) == {
            "ISO-A1", "ISO-A2", "ISO-A3"
        }
        assert set(_orders_snapshot(rep2["db_snapshot"]["orders"])) == {"ISO-B1"}
        # 两边都真实提交了更新
        assert rep1["db_snapshot"]["migration_log"]
        assert rep2["db_snapshot"]["migration_log"]


def test_resume_after_baseline_change_uses_original_baseline() -> None:
    with TestClient(app) as client:
        b1 = _create_baseline(
            client,
            [
                {"order_id": "RES-A1", "initial_status": "paid"},
                {"order_id": "RES-A2", "initial_status": "pending"},
            ],
            "续跑-原基准",
        )
        r1 = client.post("/api/rounds/start").json()
        assert r1["baseline_id"] == b1["baseline_id"]

        # 先让至少 2 条定稿，再中止
        deadline = time.monotonic() + 90
        snap = r1
        while time.monotonic() < deadline:
            snap = client.get(f"/api/rounds/{r1['round_id']}/status").json()
            if snap["finalized"] >= 2:
                break
            time.sleep(0.2)
        assert snap["finalized"] >= 2
        results_before = {r["node_id"]: r for r in snap["results"]}

        assert client.post(f"/api/rounds/{r1['round_id']}/abort").status_code == 200
        aborted = _wait_round(client, r1["round_id"])
        assert aborted["state"] == "aborted"

        # 中止后更换当前基准——不应影响原轮次的基准
        b2 = _create_baseline(
            client, [{"order_id": "RES-B1", "initial_status": "packed"}], "续跑-新基准"
        )
        assert client.get("/api/baselines").json()["active_baseline_id"] == (
            b2["baseline_id"]
        )

        resumed = client.post(f"/api/rounds/{r1['round_id']}/resume")
        assert resumed.status_code == 200
        body = resumed.json()
        assert body["baseline_id"] == b1["baseline_id"]
        assert body["process_count"] == 2
        assert body["provision"]["baseline_id"] == b1["baseline_id"]
        rerun = set(body["rerun_node_ids"])
        assert rerun.isdisjoint(set(results_before))
        assert len(rerun) == aborted["total"] - len(results_before)

        final = _wait_round(client, r1["round_id"])
        assert final["state"] == "completed"
        assert final["pending_count"] == 0
        assert final["counts"] == {"passed": 5, "failed": 2, "skipped": 1}

        report = client.get(f"/api/rounds/{r1['round_id']}/report").json()
        assert report["baseline_id"] == b1["baseline_id"]
        assert report["db_snapshot"]["baseline_id"] == b1["baseline_id"]
        # 续跑从原基准重新备库：两份 provision 都来自 b1
        assert [p["baseline_id"] for p in report["provisions"]] == [
            b1["baseline_id"], b1["baseline_id"]
        ]
        assert set(_orders_snapshot(report["db_snapshot"]["orders"])) == {
            "RES-A1", "RES-A2"
        }

        # 历史结果 process_seq=1 保留，补跑项为 2
        seq_by_node = {
            r["node_id"]: r["process_seq"] for r in final["results"]
        }
        for nid in results_before:
            assert seq_by_node[nid] == 1
        assert {nid for nid, s in seq_by_node.items() if s == 2} == rerun
        assert report["cumulative_process_count"] == 2
