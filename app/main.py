"""FastAPI 应用：在 /docs 上即可更换样例基准、启动、中止、放行与续跑 pytest 回归。"""
from __future__ import annotations

from typing import Any

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .baselines import DEFAULT_ORDERS, BaselineError, BaselineStore
from .runner import Runner, RunnerError
from .store import RoundStore, utc_now

store = RoundStore()
baselines = BaselineStore(store.data_dir)
runner = Runner(store, baselines)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 服务重启后，把失去进程的 running 轮次标记为 aborted，等待续跑
    runner.recover_on_startup()
    # 首次启动若无基准，自动建立内置样例基准
    try:
        baselines.ensure_active()
    except BaselineError:
        pass
    yield


app = FastAPI(
    title="pytest 续跑 API（订单库迁移回归）",
    description=(
        "订单库迁移回归：真实改表并提交样例订单更新。\n\n"
        "1. 在「样例基准」分组用一批订单号和初始状态更换样例基准，"
        "得到 `baseline_id`；\n"
        "2. 在「轮次」分组启动回归（受理时选定当前基准，之后换基准只影响新轮次）；\n"
        "3. 中止后 `resume` 仍从原基准备库，只补无最终结果的用例；\n"
        "4. 报告显示实际使用的基准号、每次备库与库改动快照。"
    ),
    version="1.1.0",
    lifespan=lifespan,
    openapi_tags=[
        {"name": "样例基准", "description": "更换样例订单基准（订单号+初始状态），取得基准号"},
        {"name": "轮次", "description": "启动 / 中止 / 放行 / 续跑回归，并查询状态与报告"},
        {"name": "运维", "description": "健康检查"},
    ],
)


class OrderSeed(BaseModel):
    order_id: str = Field(..., description="样例订单号")
    initial_status: str = Field(..., description="初始状态")


class BaselineCreateRequest(BaseModel):
    orders: list[OrderSeed] = Field(
        ..., description="一批订单号和初始状态；整批替换样例基准"
    )
    name: str | None = Field(None, description="可选基准名称")
    activate: bool = Field(
        True, description="创建后立即设为当前基准（只影响之后受理的新轮次）"
    )


def _round_id_or_404(round_id: str | None) -> str:
    rid = round_id or store.latest_round_id()
    if not rid or rid not in store.list_rounds():
        raise HTTPException(status_code=404, detail="轮次不存在")
    return rid


def _baseline_summary(meta: dict[str, Any] | None) -> dict[str, Any] | None:
    if not meta:
        return None
    return {
        "baseline_id": meta["baseline_id"],
        "created_at": meta.get("created_at"),
        "name": meta.get("name"),
        "source": meta.get("source"),
        "order_count": meta.get(
            "order_count", len(meta.get("orders", []))
        ),
    }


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
        "baseline_id": meta.get("baseline_id"),
        "baseline": meta.get("baseline"),
        "provision": meta.get("provision"),
        "provisions": meta.get("provisions", []),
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
        "attempted_process_count": max(
            int(meta.get("process_count", 0)),
            int((meta.get("provision") or {}).get("seq", 0) or 0),
        ),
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


# ---------------- 基准 ----------------
@app.get("/api/baselines", summary="列出全部样例基准（含当前基准）", tags=["样例基准"])
def list_baselines() -> dict[str, Any]:
    active = baselines.active_metadata()
    return {
        "active_baseline_id": active["baseline_id"] if active else None,
        "baselines": baselines.list_baselines(),
        "default_orders": DEFAULT_ORDERS,
    }


@app.post(
    "/api/baselines",
    status_code=201,
    summary="用一批订单号和初始状态更换样例基准，并取得基准号", tags=["样例基准"]
)
def create_baseline(payload: BaselineCreateRequest) -> dict[str, Any]:
    try:
        meta = baselines.create(
            [o.model_dump() for o in payload.orders],
            name=payload.name,
            source="api",
            activate=payload.activate,
        )
    except BaselineError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    response = {
        "baseline_id": meta["baseline_id"],
        "created_at": meta["created_at"],
        "name": meta.get("name"),
        "order_count": meta["order_count"],
        "orders": meta["orders"],
        "activated": payload.activate,
        "active_baseline_id": baselines.active_id(),
        "note": "之后受理的新轮次将使用该基准；已在跑的轮次保持受理时的基准",
    }
    return response


@app.get("/api/baselines/active", summary="查看当前基准", tags=["样例基准"])
def active_baseline() -> dict[str, Any]:
    try:
        meta = baselines.ensure_active()
    except BaselineError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    return {
        "baseline_id": meta["baseline_id"],
        "baseline": _baseline_summary(meta),
        "orders": meta.get("orders", []),
        "template_db": str(baselines.template_file(meta["baseline_id"])),
    }


@app.post("/api/baselines/{baseline_id}/activate", summary="把已有基准设为当前基准", tags=["样例基准"])
def activate_baseline(baseline_id: str) -> dict[str, Any]:
    try:
        baselines.set_active(baseline_id)
        meta = baselines.load_metadata(baseline_id)
    except BaselineError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "active_baseline_id": baseline_id,
        "baseline": _baseline_summary(meta),
        "note": "只影响之后受理的新轮次",
    }


@app.get("/api/baselines/{baseline_id}", summary="查看指定基准（含订单列表）", tags=["样例基准"])
def get_baseline(baseline_id: str) -> dict[str, Any]:
    try:
        meta = baselines.load_metadata(baseline_id)
    except BaselineError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "baseline_id": meta["baseline_id"],
        "created_at": meta.get("created_at"),
        "name": meta.get("name"),
        "source": meta.get("source"),
        "order_count": meta["order_count"],
        "orders": meta["orders"],
        "active": baselines.active_id() == baseline_id,
        "template_db": str(baselines.template_file(baseline_id)),
    }


# ---------------- 轮次 ----------------
@app.post("/api/rounds/start", status_code=201, summary="启动一轮新的回归测试", tags=["轮次"])
def start_round(
    baseline_id: str | None = Query(
        None,
        description="可选：指定本轮基准号；缺省使用当前基准。受理后本轮回定此基准",
    )
) -> dict[str, Any]:
    if baseline_id:
        try:
            baselines.load_metadata(baseline_id)
        except BaselineError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if not baselines.template_file(baseline_id).exists():
            raise HTTPException(status_code=400, detail="指定基准的模板库不存在")
    try:
        round_meta = runner.start(baseline_id)
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _snapshot(round_meta["round_id"])


@app.post("/api/rounds/{round_id}/abort", summary="中止当前测试子进程（不再续跑语义）", tags=["轮次"])
def abort_round(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    try:
        detail = runner.abort(round_id)
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {**detail, "round": _snapshot(round_id)}


@app.post(
    "/api/rounds/{round_id}/suspend",
    summary="中止当前进程，保留结果，后续可续跑", tags=["轮次"]
)
def suspend_round(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    try:
        detail = runner.suspend(round_id)
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {**detail, "round": _snapshot(round_id)}


@app.post(
    "/api/rounds/{round_id}/release-wait",
    summary="放行停在清理阶段等待的用例（删除等待并写入放行标记）", tags=["轮次"]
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


@app.post(
    "/api/rounds/{round_id}/resume",
    summary="按原轮次续跑（仅补跑无最终结果的用例；备库失败可重试）", tags=["轮次"]
)
def resume_round(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    try:
        runner.resume(round_id)
    except RunnerError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _snapshot(round_id)


@app.get("/api/rounds", summary="列出所有轮次（含各自受理时的基准号）", tags=["轮次"])
def list_rounds() -> dict[str, Any]:
    items = []
    for rid in store.list_rounds():
        snap = _snapshot(rid)
        items.append(
            {
                "round_id": rid,
                "state": snap["state"],
                "baseline_id": snap["baseline_id"],
                "total": snap["total"],
                "finalized": snap["finalized"],
                "counts": snap["counts"],
                "process_count": snap["process_count"],
                "teardown_waiting": snap["teardown_waiting"],
            }
        )
    return {
        "rounds": items,
        "latest": store.latest_round_id(),
        "active_baseline_id": baselines.active_id(),
    }


@app.get("/api/rounds/{round_id}/status", summary="查询轮次状态（含基准与备库信息）", tags=["轮次"])
def round_status(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    return _snapshot(round_id)


@app.get("/api/rounds/latest/status", summary="查询最新轮次状态", tags=["轮次"])
def latest_status() -> dict[str, Any]:
    return _snapshot(_round_id_or_404(None))


@app.get(
    "/api/rounds/{round_id}/report",
    summary="获取回归报告（实际基准、库改动、历史结果+补跑项+进程数）", tags=["轮次"]
)
def round_report(round_id: str) -> dict[str, Any]:
    _round_id_or_404(round_id)
    snap = _snapshot(round_id)
    results = {r["node_id"]: r for r in snap["results"]}
    return {
        "round_id": round_id,
        "state": snap["state"],
        "baseline_id": snap["baseline_id"],
        "baseline": snap["baseline"],
        "provision": snap["provision"],
        "provisions": snap["provisions"],
        "db_snapshot": (snap["last_process"] or {}).get("db_snapshot"),
        "summary": {
            "total": snap["total"],
            "passed": snap["counts"]["passed"],
            "failed": snap["counts"]["failed"],
            "skipped": snap["counts"]["skipped"],
            "pending": snap["pending_count"],
        },
        "cumulative_process_count": snap["process_count"],
        "attempted_process_count": snap["attempted_process_count"],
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


@app.get("/health", summary="健康检查", tags=["运维"])
def health() -> dict[str, str]:
    return {"status": "ok"}
