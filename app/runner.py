"""pytest 子进程的启动、监控、中止与续跑。

设计要点：
- 每个轮次的每次“启动/续跑”对应一个独立 pytest 子进程，进程序号
  process_seq 单调递增并累计写入轮次元数据（process_count）。
- 结果由 pytest 插件在用例**清理（teardown）结束后**才写入分片，因此
  子进程被中止时，正在执行、尚未走完清理的用例不会有最终结果，续跑时
  自然被重新执行。
- watchdog 线程负责 wait() 回收子进程并做终态落盘；服务重启时通过
  recover_on_startup 把“孤儿 running 轮次”标记为 aborted，等待续跑。
"""
from __future__ import annotations

import os
import signal
import subprocess
import threading
from datetime import datetime
from typing import Any

from . import config
from .store import RoundStore, utc_now


class RunnerError(Exception):
    """业务语义错误（如运行中重复启动、进程未退出就续跑）。"""


class ProcessHandle:
    def __init__(
        self,
        round_id: str,
        seq: int,
        proc: subprocess.Popen,
        node_ids: list[str],
        kind: str,
    ) -> None:
        self.round_id = round_id
        self.seq = seq
        self.proc = proc
        self.node_ids = node_ids
        self.kind = kind  # "start" | "resume"
        self.aborted = False
        self.exit_code: int | None = None
        self.started_at = utc_now()
        self.finished_at: str | None = None


class Runner:
    def __init__(self, store: RoundStore) -> None:
        self.store = store
        # round_id -> 当前（最近）子进程句柄
        self._handles: dict[str, ProcessHandle] = {}
        self._lock = threading.RLock()

    # ---------------- 公共查询 ----------------
    def is_process_alive(self, round_id: str) -> bool:
        handle = self._handles.get(round_id)
        if handle is None:
            return False
        rc = handle.proc.poll()
        return rc is None

    def current_handle(self, round_id: str) -> ProcessHandle | None:
        return self._handles.get(round_id)

    # ---------------- 启动 ----------------
    def start(self) -> dict[str, Any]:
        round_id = "round-" + datetime.utcnow().strftime("%Y%m%d-%H%M%S-%f")[:-3]
        meta = self.store.create_round(round_id)

        node_ids = self._collect_only(round_id)
        if not node_ids:
            meta["state"] = "failed"
            self.store.save_round(round_id, meta)
            raise RunnerError("collect-only 未收集到任何用例")
        self.store.save_collection(round_id, node_ids)

        meta["total"] = len(node_ids)
        meta["state"] = "running"
        meta["process_count"] = 1
        self.store.save_round(round_id, meta)

        self._spawn(round_id, seq=1, node_ids=node_ids, kind="start", meta=meta)
        return self.store.load_round(round_id)

    # ---------------- 续跑 ----------------
    def resume(self, round_id: str) -> dict[str, Any]:
        with self._lock:
            meta = self.store.load_round(round_id)
            if meta["state"] == "running" or self.is_process_alive(round_id):
                raise RunnerError("旧的测试进程尚未退出，不能续跑")
            if meta["state"] == "completed":
                raise RunnerError("该轮次已完成，无需续跑")

            all_ids = self.store.load_collection(round_id)
            finalized = set(self.store.merged_results(round_id).keys())
            pending = [nid for nid in all_ids if nid not in finalized]
            if not pending:
                raise RunnerError("没有缺少最终结果的用例，无需续跑")

            seq = int(meta["process_count"]) + 1
            meta["rerun_node_ids"] = sorted(
                set(meta.get("rerun_node_ids", [])) | set(pending)
            )
            meta["abort_requested"] = False
            meta["state"] = "running"
            meta["process_count"] = seq
            self.store.save_round(round_id, meta)
            self.store.clear_release_flag(round_id)
            self.store.append_event(
                round_id,
                {
                    "event": "process_resume",
                    "seq": seq,
                    "node_count": len(pending),
                    "node_ids": pending,
                },
            )
            self._spawn(round_id, seq=seq, node_ids=pending, kind="resume", meta=meta)
            return self.store.load_round(round_id)

    # ---------------- 中止 ----------------
    def abort(self, round_id: str) -> dict[str, Any]:
        with self._lock:
            handle = self._handles.get(round_id)
            if handle is None or not self.is_process_alive(round_id):
                raise RunnerError("当前没有运行中的测试进程")
            meta = self.store.load_round(round_id)
            meta["abort_requested"] = True
            self.store.save_round(round_id, meta)
            self.store.append_event(
                round_id, {"event": "abort_requested", "seq": handle.seq}
            )
            # 放行可能正停在清理阶段的用例，让 SIGTERM 尽快生效
            self.store.release_flag(round_id).touch(exist_ok=True)

            handle.aborted = True
            self._terminate(handle.proc)
            return {"detail": f"已向测试进程 seq={handle.seq} 发送终止信号"}

    # ---------------- 服务重启恢复 ----------------
    def recover_on_startup(self) -> None:
        for round_id in self.store.list_rounds():
            try:
                meta = self.store.load_round(round_id)
            except Exception:
                continue
            handle = self._handles.get(round_id)
            alive = handle is not None and handle.proc.poll() is None
            if meta.get("state") == "running" and not alive:
                meta["state"] = "aborted"
                meta["abort_requested"] = True
                self.store.save_round(round_id, meta)
                self.store.append_event(
                    round_id,
                    {"event": "recovered_orphan_running"},
                )

    # ---------------- 内部实现 ----------------
    def _pytest_cmd(
        self, round_id: str, seq: int, node_ids: list[str], collect: bool
    ) -> list[str]:
        rdir = self.store.round_dir(round_id)
        cmd = [
            str(config.PYTHON_BIN),
            "-m",
            "pytest",
            "-p",
            "pytest_rerun_plugin",
            f"--round-dir={rdir}",
            f"--process-seq={seq}",
        ]
        if collect:
            # 仅 -q：输出扁平的 node id 行；加 -v 会变成树状结构
            cmd.extend(["--collect-only", "-q"])
        else:
            cmd.append("-v")
            for nid in node_ids:
                cmd.append(f"--only={nid}")
        cmd.append(str(config.REGRESSION_DIR))
        return cmd

    def _collect_only(self, round_id: str) -> list[str]:
        self.store.append_event(round_id, {"event": "collect_started"})
        proc = subprocess.run(
            self._pytest_cmd(round_id, seq=0, node_ids=[], collect=True),
            cwd=config.REGRESSION_DIR,
            capture_output=True,
            text=True,
            timeout=120,
        )
        node_ids: list[str] = []
        for line in proc.stdout.splitlines():
            line = line.strip()
            # collect-only -q 每行形如 "tests/test_a.py::test_ok_one"
            if "::" in line and not line.startswith(("=", "-")):
                node_ids.append(line)
        # 去重并保序
        seen: set[str] = set()
        unique = [n for n in node_ids if not (n in seen or seen.add(n))]
        self.store.append_event(
            round_id,
            {
                "event": "collect_finished",
                "exit_code": proc.returncode,
                "node_count": len(unique),
            },
        )
        return unique

    def _spawn(
        self,
        round_id: str,
        seq: int,
        node_ids: list[str],
        kind: str,
        meta: dict[str, Any],
    ) -> None:
        env = dict(os.environ)
        env["PYTHONPATH"] = (
            str(config.REGRESSION_DIR)
            + os.pathsep
            + env.get("PYTHONPATH", "")
        )
        log_path = self.store.round_dir(round_id) / f"pytest-{seq}.log"
        log_fh = log_path.open("w", encoding="utf-8")
        proc = subprocess.Popen(
            self._pytest_cmd(round_id, seq, node_ids, collect=False),
            cwd=config.REGRESSION_DIR,
            env=env,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,  # 独立进程组，整组终止
        )
        handle = ProcessHandle(round_id, seq, proc, node_ids, kind)
        with self._lock:
            self._handles[round_id] = handle
        meta["last_process"] = {
            "seq": seq,
            "kind": kind,
            "pid": proc.pid,
            "node_count": len(node_ids),
            "started_at": handle.started_at,
            "log_file": str(log_path),
        }
        self.store.save_round(round_id, meta)
        self.store.append_event(
            round_id,
            {
                "event": "process_started",
                "seq": seq,
                "kind": kind,
                "pid": proc.pid,
                "node_ids": node_ids,
            },
        )
        threading.Thread(
            target=self._watch, args=(handle, log_fh), daemon=True
        ).start()

    def _watch(self, handle: ProcessHandle, log_fh) -> None:
        rc = handle.proc.wait()
        handle.exit_code = rc
        handle.finished_at = utc_now()
        log_fh.close()
        with self._lock:
            meta = self.store.load_round(handle.round_id)
            results = self.store.merged_results(handle.round_id)
            total = int(meta.get("total", 0))
            self.store.append_event(
                handle.round_id,
                {
                    "event": "process_exited",
                    "seq": handle.seq,
                    "exit_code": rc,
                    "aborted": handle.aborted,
                    "finalized_now": len(results),
                },
            )
            if not handle.aborted:
                if total and len(results) >= total:
                    meta["state"] = "completed"
                else:
                    # 未被人工中止却没跑全：进程异常，等待续跑
                    meta["state"] = "aborted"
            else:
                meta["state"] = "aborted"
            meta["last_process"] = {
                **(meta.get("last_process") or {}),
                "exit_code": rc,
                "finished_at": handle.finished_at,
            }
            self.store.save_round(handle.round_id, meta)

    def _terminate(self, proc: subprocess.Popen) -> None:
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            proc.wait(timeout=config.KILL_GRACE_SECONDS)
            return
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=config.KILL_GRACE_SECONDS)
