"""FastAPI 应用：在 /docs 上即可启动、中止、放行与续跑 pytest 回归。"""
from __future__ import annotations

from typing import Any

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .runner import Runner, RunnerError
from .store import RoundStore, utc_now

store = RoundStore()
runner = Runner(store)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 服务重启后，把失去进程的 running 轮次标记为 aborted，等待续跑
    runner.recover_on_startup()
    yield


app = FastAPI(
    title="pytest 续跑 API",
    description=(
        "CI 测试进程中途退出后，按原轮次续跑回归。"
        "用例仅在清理（teardown）结束后才写入最终结果，"
        "续跑只执行尚无最终结果的用例，报告保留历史通过/失败结果。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def _round_id_or_404(round_id: str | None) -> str:
    rid = round_id or store.latest_round_id()
    if not rid or rid not in store.list_rounds():
        raise HTTPException(status_code=404, detail="轮次不存在")
    return rid


def _snapshot(round_id: str) -> dict[str, Any]:
    meta = store.load_round(round_id)
    results = store.merged_results(round_id)
    all_ids = store.load_collection(round_id)
    finalized_ids = set(results.keys())
    pending = [nid for nid in all_ids if nid not in finalized_ids]
    waiting = store.read_wait_flag(round_id)

    passed = sorted(n for n, r in results.items() if r["outcome"] == "passed")
    failed = sorted(n for n, r in results.items() if r["outcome"] == "failed")
    skipped = sorted(n for n, r in results.items() if r["outcome"] == "skipped")

    handle = runner.current_handle(round_id)
    process_alive = runner.is_process_alive(round_id)
    last = meta.get("last_process") or {}
    if handle is not None:
        last = {
            **last,
            "seq": handle.seq,
            "pid": handle.proc.pid,
            "alive": process_alive,
            "aborted": handle.aborted,
            "exit_code": handle.exit_code,
        }

    return {
        "round_id": round_id,
        "state": meta["state"],
        "created_at": meta["created_at"],
        "updated_at": meta["updated_at"],
        "total": meta.get("total", len(all_ids)),
        "finalized": len(results),
        "pending_count": len(pending),
        "pending_node_ids": pending,
        "counts": {
            "passed": len(passed),
            "failed": len(failed),
            "skipped": len(skipped),
        },
        "process_count": meta.get("process_count", 0),
        "rerun_node_ids": meta.get("rerun_node_ids", []),
        "abort_requested": meta.get("abort_requested", False),
        "teardown_waiting": {
            "in_wait": waiting is not None,
            "node_id": waiting,
            "release_flag_present": store.release_flag(round_id).exists(),
        },
        "last_process": last,
        "results": [results[nid] for nid in sorted(results)],
        "events": store.read_events(round_id),
    }


@app.post("/api/rounds/start", status_code=201, summary="启动一轮新的回归测试")
def start_round() -> dict[str, Any]:
    try:
        return _snapshot(runner.start()["round_id"])
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/rounds/{round_id}/abort", summary="中止当前测试子进程")
def abort_round(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    try:
        detail = runner.abort(round_id)
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {**detail, "round": _snapshot(round_id)}


@app.post(
    "/api/rounds/{round_id}/release-wait",
    summary="放行停在清理阶段等待的用例（删除等待并写入放行标记）",
)
def release_teardown_wait(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    waiting = store.read_wait_flag(round_id)
    if waiting is None:
        raise HTTPException(status_code=409, detail="当前没有用例停在清理阶段")
    store.release_flag(round_id).touch(exist_ok=True)
    store.append_event(
        round_id, {"event": "teardown_released", "node_id": waiting}
    )
    return {"detail": f"已放行 {waiting}", "round": _snapshot(round_id)}


@app.post("/api/rounds/{round_id}/resume", summary="按原轮次续跑（仅补跑无最终结果的用例）")
def resume_round(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    try:
        runner.resume(round_id)
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _snapshot(round_id)


@app.get("/api/rounds", summary="列出所有轮次")
def list_rounds() -> dict[str, Any]:
    items = []
    for rid in store.list_rounds():
        snap = _snapshot(rid)
        items.append(
            {
                "round_id": rid,
                "state": snap["state"],
                "total": snap["total"],
                "finalized": snap["finalized"],
                "counts": snap["counts"],
                "process_count": snap["process_count"],
                "teardown_waiting": snap["teardown_waiting"],
            }
        )
    return {"rounds": items, "latest": store.latest_round_id()}


@app.get("/api/rounds/{round_id}/status", summary="查询轮次状态（含清理阶段等待信息）")
def round_status(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    return _snapshot(round_id)


@app.get("/api/rounds/latest/status", summary="查询最新轮次状态")
def latest_status() -> dict[str, Any]:
    return _snapshot(_round_id_or_404(None))


@app.get("/api/rounds/{round_id}/report", summary="获取回归报告（保留历史结果+补跑项+进程数）")
def round_report(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    snap = _snapshot(round_id)
    results = {r["node_id"]: r for r in snap["results"]}
    return {
        "round_id": round_id,
        "state": snap["state"],
        "summary": {
            "total": snap["total"],
            "passed": snap["counts"]["passed"],
            "failed": snap["counts"]["failed"],
            "skipped": snap["counts"]["skipped"],
            "pending": snap["pending_count"],
        },
        "cumulative_process_count": snap["process_count"],
        "rerun_node_ids": snap["rerun_node_ids"],
        "passed": [
            results[nid] for nid in sorted(results) if results[nid]["outcome"] == "passed"
        ],
        "failed": [
            results[nid] for nid in sorted(results) if results[nid]["outcome"] == "failed"
        ],
        "pending_node_ids": snap["pending_node_ids"],
        "teardown_waiting": snap["teardown_waiting"],
        "generated_at": utc_now(),
    }


@app.get("/health", summary="健康检查")
def health() -> dict[str, str]:
    return {"status": "ok"}
