"""场景二：子进程中途被中止，等旧进程退出后按原轮次续跑剩余用例。"""
from __future__ import annotations

import time

from fastapi.testclient import TestClient

from app.main import app


def _poll(client: TestClient, rid: str, predicate, timeout: float = 90.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = client.get(f"/api/rounds/{rid}/status").json()
        if predicate(last):
            return last
        time.sleep(0.3)
    raise AssertionError(f"等待条件超时，最后状态：{last}")


def test_abort_then_resume_runs_only_pending() -> None:
    with TestClient(app) as client:
        started = client.post("/api/rounds/start").json()
        rid = started["round_id"]
        rep_baseline = started["baseline_id"]

        # 先让前两条用例定稿，然后中止
        snap = _poll(
            client, rid, lambda s: s["finalized"] >= 2, timeout=60.0
        )
        finalized_before = snap["finalized"]
        results_before = {r["node_id"]: r for r in snap["results"]}

        abort_resp = client.post(f"/api/rounds/{rid}/abort")
        assert abort_resp.status_code == 200

        # 状态变为 aborted，进程被回收（watchdog 线程落盘）
        snap = _poll(client, rid, lambda s: s["state"] == "aborted")
        assert snap["last_process"]["alive"] is False
        assert snap["abort_requested"] is True

        # 旧进程退出前禁止续跑——此时进程已退出，续跑应成功
        resumed = client.post(f"/api/rounds/{rid}/resume")
        assert resumed.status_code == 200
        body = resumed.json()
        assert body["state"] == "running"
        assert body["process_count"] == 2

        # 续跑只执行尚无最终结果的用例
        rerun = set(body["rerun_node_ids"])
        already = set(results_before)
        assert rerun.isdisjoint(already)
        assert len(rerun) == snap["total"] - finalized_before
        events = [e for e in body["events"] if e["event"] == "process_resume"]
        assert events[-1]["node_count"] == len(rerun)

        # 可能再次停在清理等待，放行之
        try:
            waiting = _poll(
                client,
                rid,
                lambda s: s["teardown_waiting"]["in_wait"]
                or s["state"] in {"completed", "aborted"},
                timeout=60.0,
            )
            if waiting["teardown_waiting"]["in_wait"]:
                assert client.post(
                    f"/api/rounds/{rid}/release-wait"
                ).status_code == 200
        except AssertionError:
            pass

        final = _poll(client, rid, lambda s: s["state"] == "completed", timeout=90.0)
        assert final["pending_count"] == 0
        assert final["process_count"] == 2
        assert final["counts"]["passed"] == 5
        assert final["counts"]["failed"] == 2
        assert final["counts"]["skipped"] == 1

        # 历史结果保留：首轮定稿的结果 process_seq 仍为 1，补跑项为 2
        report = client.get(f"/api/rounds/{rid}/report").json()
        status = client.get(f"/api/rounds/{rid}/status").json()
        seq_by_node = {r["node_id"]: r["process_seq"] for r in status["results"]}
        for nid in already:
            assert seq_by_node[nid] == 1
        seq2 = {nid for nid, seq in seq_by_node.items() if seq == 2}
        assert seq2 == rerun
        assert set(report["rerun_node_ids"]) == rerun
        assert report["cumulative_process_count"] == 2

        # 两个结果分片文件均存在
        from app import config

        rdir = config.DATA_DIR / "rounds" / rid
        assert (rdir / "results-1.jsonl").exists()
        assert (rdir / "results-2.jsonl").exists()
        # 两次执行各有一份独立备库，且都来自本轮基准
        assert (rdir / "orders-1.db").exists()
        assert (rdir / "orders-2.db").exists()
        assert report["baseline_id"] == rep_baseline
        assert {p["baseline_id"] for p in report["provisions"]} == {
            rep_baseline
        }


def test_resume_without_abort_is_rejected_while_running() -> None:
    with TestClient(app) as client:
        rid = client.post("/api/rounds/start").json()["round_id"]
        _poll(client, rid, lambda s: s["state"] == "running")
        resp = client.post(f"/api/rounds/{rid}/resume")
        assert resp.status_code == 409
        # 清理，避免悬挂进程影响其他用例
        client.post(f"/api/rounds/{rid}/abort")
        _poll(client, rid, lambda s: s["state"] == "aborted")
