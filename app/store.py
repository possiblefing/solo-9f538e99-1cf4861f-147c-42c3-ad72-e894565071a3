"""轮次状态的持久化层。

目录布局（每个轮次一个目录）::

    DATA_DIR/rounds/<round_id>/
        round.json              # 轮次元数据（原子写）
        all_node_ids.json       # 首轮 collect-only 得到的全部 node id
        events.log              # 追加事件（JSON Lines）
        results-<seq>.jsonl     # 第 seq 个 pytest 子进程实时写入的最终结果
        teardown_wait.flag      # 存在表示有用例正停在清理阶段（内容为 node id）
        teardown_release.flag   # API 端创建，放行正在清理阶段等待的用例

所有写操作都通过临时文件 + os.replace 原子落盘（事件/分片为追加写，
单进程内串行 append，跨进程各写各的分片，互不冲突）。
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import config


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    os_replace(tmp, path)


def os_replace(src: Path, dst: Path) -> None:
    import os

    os.replace(src, dst)


class RoundStore:
    """管理轮次目录与状态文件；进程内用一把锁串行化 API 侧的写操作。"""

    def __init__(self, data_dir: Path | None = None) -> None:
        self.data_dir = data_dir or config.DATA_DIR
        self.rounds_dir = self.data_dir / "rounds"
        self.rounds_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._latest_file = self.data_dir / "latest_round"

    # ---------- 路径 ----------
    def round_dir(self, round_id: str) -> Path:
        return self.rounds_dir / round_id

    def round_file(self, round_id: str) -> Path:
        return self.round_dir(round_id) / config.ROUND_FILE

    def events_file(self, round_id: str) -> Path:
        return self.round_dir(round_id) / config.EVENTS_FILE

    def collection_file(self, round_id: str) -> Path:
        return self.round_dir(round_id) / config.COLLECTION_FILE

    def shard_file(self, round_id: str, seq: int) -> Path:
        return self.round_dir(round_id) / f"results-{seq}.jsonl"

    def wait_flag(self, round_id: str) -> Path:
        return self.round_dir(round_id) / config.TEARDOWN_WAIT_FLAG

    def release_flag(self, round_id: str) -> Path:
        return self.round_dir(round_id) / config.TEARDOWN_RELEASE_FLAG

    # ---------- 轮次元数据 ----------
    def create_round(
        self,
        round_id: str,
        baseline: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """创建轮次。``baseline`` 在**受理时**快照写入，后续更换基准不影响。"""
        with self._lock:
            rdir = self.round_dir(round_id)
            rdir.mkdir(parents=True, exist_ok=True)
            meta = {
                "round_id": round_id,
                "state": "created",
                "created_at": utc_now(),
                "updated_at": utc_now(),
                "total": 0,
                "process_count": 0,
                "last_process": None,
                "rerun_node_ids": [],
                "abort_requested": False,
                "baseline_id": None,
                "baseline": None,
                "provisions": [],
                "provision": None,
            }
            if baseline is not None:
                meta["baseline_id"] = baseline["baseline_id"]
                meta["baseline"] = {
                    "baseline_id": baseline["baseline_id"],
                    "created_at": baseline.get("created_at"),
                    "name": baseline.get("name"),
                    "order_count": baseline.get(
                        "order_count", len(baseline.get("orders", []))
                    ),
                    "source": baseline.get("source"),
                }
            atomic_write_json(self.round_file(round_id), meta)
            self._latest_file.write_text(round_id, encoding="utf-8")
            self.append_event(round_id, {"event": "round_created"})
            return meta

    def load_round(self, round_id: str) -> dict[str, Any]:
        return json.loads(self.round_file(round_id).read_text(encoding="utf-8"))

    def save_round(self, round_id: str, meta: dict[str, Any]) -> None:
        with self._lock:
            meta["updated_at"] = utc_now()
            atomic_write_json(self.round_file(round_id), meta)

    def latest_round_id(self) -> str | None:
        if not self._latest_file.exists():
            return None
        return self._latest_file.read_text(encoding="utf-8").strip() or None

    def list_rounds(self) -> list[str]:
        if not self.rounds_dir.exists():
            return []
        return sorted(p.name for p in self.rounds_dir.iterdir() if p.is_dir())

    # ---------- collect-only 结果 ----------
    def save_collection(self, round_id: str, node_ids: list[str]) -> None:
        with self._lock:
            atomic_write_json(
                self.collection_file(round_id), sorted(set(node_ids))
            )

    def load_collection(self, round_id: str) -> list[str]:
        path = self.collection_file(round_id)
        if not path.exists():
            return []
        return json.loads(path.read_text(encoding="utf-8"))

    # ---------- 事件 ----------
    def append_event(self, round_id: str, event: dict[str, Any]) -> None:
        event = {"ts": utc_now(), **event}
        with self._lock:
            with self.events_file(round_id).open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(event, ensure_ascii=False) + "\n")

    def read_events(self, round_id: str) -> list[dict[str, Any]]:
        path = self.events_file(round_id)
        if not path.exists():
            return []
        return [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    # ---------- 结果分片 ----------
    def append_result(self, round_id: str, seq: int, result: dict[str, Any]) -> None:
        """pytest 子进程通过插件调用；API 侧只读合并。"""
        line = json.dumps(result, ensure_ascii=False) + "\n"
        with self.shard_file(round_id, seq).open("a", encoding="utf-8") as fh:
            fh.write(line)

    def merged_results(self, round_id: str) -> dict[str, dict[str, Any]]:
        """合并所有分片，node id 相同时后写的进程覆盖旧值（仅可能发生在
        被中止的进程已写结果但 API 仍决定补跑的极端场景）。"""
        merged: dict[str, dict[str, Any]] = {}
        for shard in sorted(self.round_dir(round_id).glob(config.RESULT_SHARD_GLOB)):
            for line in shard.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                item = json.loads(line)
                merged[item["node_id"]] = item
        return merged

    # ---------- 清理阶段等待标记 ----------
    def read_wait_flag(self, round_id: str) -> str | None:
        path = self.wait_flag(round_id)
        if not path.exists():
            return None
        return path.read_text(encoding="utf-8").strip() or None

    def clear_release_flag(self, round_id: str) -> None:
        path = self.release_flag(round_id)
        if path.exists():
            path.unlink()
