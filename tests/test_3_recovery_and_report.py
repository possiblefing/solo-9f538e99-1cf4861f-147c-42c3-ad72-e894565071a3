"""场景三：服务重启后，失去进程的 running 轮次被标记为 aborted，可续跑。"""
from __future__ import annotations

from app.baselines import BaselineStore
from app.config import DATA_DIR
from app.runner import Runner
from app.store import RoundStore


def test_orphan_running_round_is_recovered_on_startup() -> None:
    store = RoundStore(DATA_DIR)
    baselines = BaselineStore(DATA_DIR)
    baseline = baselines.ensure_active()
    rid = store.create_round("round-orphan-test", baseline)["round_id"]
    store.save_collection(rid, ["tests/test_a_passing.py::test_ok_one"])
    meta = store.load_round(rid)
    meta["state"] = "running"
    meta["total"] = 1
    meta["process_count"] = 1
    store.save_round(rid, meta)

    # 模拟新进程启动：没有任何句柄，恢复逻辑应把 running 改成 aborted
    fresh_runner = Runner(store)
    fresh_runner.recover_on_startup()

    after = store.load_round(rid)
    assert after["state"] == "aborted"
    assert after["abort_requested"] is True
    events = [e["event"] for e in store.read_events(rid)]
    assert "recovered_orphan_running" in events

    # 恢复后可以正常续跑（经由主应用的 runner，同一份 store）
    from fastapi.testclient import TestClient

    from app.main import app

    with TestClient(app) as client:
        resp = client.post(f"/api/rounds/{rid}/resume")
        assert resp.status_code == 200
        import time

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            status = client.get(f"/api/rounds/{rid}/status").json()
            if status["state"] == "completed":
                break
            time.sleep(0.3)
        status = client.get(f"/api/rounds/{rid}/status").json()
        assert status["state"] == "completed"
        assert status["counts"]["passed"] == 1
        assert status["process_count"] == 2
