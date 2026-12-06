"""pytest 子进程的启动、监控、中止与续跑。

设计要点：
- 每个轮次的每次“启动/续跑”对应一个独立 pytest 子进程，进程序号
  process_seq 单调递增并累计写入轮次元数据（process_count）。
- 结果由 pytest 插件在用例**清理（teardown）结束后**才写入分片，因此
  子进程被中止时，正在执行、尚未走完清理的用例不会有最终结果，续跑时
  自然被重新执行。
- watchdog 线程负责 wait() 回收子进程并做终态落盘；服务重启时通过
  recover_on_startup 把“孤儿 running 轮次”标记为 aborted，等待续跑。
- 轮次受理时快照当前样例订单基准；每次启动/续跑前都按本轮基准重新备一份
  独占可写 SQLite 库，备库失败则不启动 pytest，保留原因供续跑重试。
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import config
from .baselines import BaselineError, BaselineStore, ProvisionError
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
    def __init__(
        self, store: RoundStore, baselines: BaselineStore | None = None
    ) -> None:
        self.store = store
        self.baselines = baselines or BaselineStore(store.data_dir)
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
    def start(self, baseline_id: str | None = None) -> dict[str, Any]:
        # 受理时选定基准：指定优先，否则用当前基准；此后更换基准只影响新轮次
        try:
            if baseline_id:
                baseline = self.baselines.load_metadata(baseline_id)
            else:
                baseline = self.baselines.ensure_active()
        except BaselineError as exc:
            raise RunnerError(str(exc)) from exc
        round_id = "round-" + datetime.now(timezone.utc).strftime(
            "%Y%m%d-%H%M%S-%f"
        )[:-3]
        meta = self.store.create_round(round_id, baseline)
        self.store.append_event(
            round_id,
            {
                "event": "baseline_selected",
                "baseline_id": meta["baseline_id"],
            },
        )

        node_ids = self._collect_only(round_id)
        if not node_ids:
            meta["state"] = "failed"
            self.store.save_round(round_id, meta)
            raise RunnerError("collect-only 未收集到任何用例")
        self.store.save_collection(round_id, node_ids)

        meta["total"] = len(node_ids)
        self.store.save_round(round_id, meta)

        # 备库失败时不启动测试；轮次保留（provision_failed），可修复后重试
        self._provision_and_spawn(
            round_id, meta, seq=1, kind="start", node_ids=node_ids
        )
        return self.store.load_round(round_id)
    # ---------------- 终止当前进程（不再续跑语义） ----------------
    def suspend(self, round_id: str) -> dict[str, Any]:
        """终止当前子进程并落终态；后续可随时续跑。"""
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
            # 先不增加计数：备库成功后才 +1，避免失败尝试虚增进程数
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
            # 每次执行都从**本轮受理时选定的基准**重新备一份干净库
            if not self._provision_and_spawn(
                round_id, meta, seq=seq, kind="resume", node_ids=pending
            ):
                # 只备库失败：测试未启动、pending 未变化，可再次续跑重试
                raise RunnerError(
                    "真实样例库备库失败："
                    f"{meta.get('provision', {}).get('reason')}；"
                    "测试未启动，可再次调用续跑重试"
                )
            return self.store.load_round(round_id)

    # ---------------- 中止 ----------------
    def abort(self, round_id: str) -> dict[str, Any]:
        return self.suspend(round_id)

    # ---------------- 服务重启恢复 ----------------
    def recover_on_startup(self) -> None:
        for round_id in self.store.list_rounds():
            try:
                meta = self.store.load_round(round_id)
            except Exception:
                continue
            handle = self._handles.get(round_id)
            alive = handle is not None and handle.proc.poll() is None
            if meta.get("state") in {"running", "provision_failed"} and not alive:
                meta["state"] = "aborted"
                meta["abort_requested"] = True
                self.store.save_round(round_id, meta)
                self.store.append_event(
                    round_id,
                    {"event": "recovered_orphan_running"},
                )

    # ---------------- 内部实现 ----------------
    def _provision_and_spawn(
        self,
        round_id: str,
        meta: dict[str, Any],
        *,
        seq: int,
        kind: str,
        node_ids: list[str],
    ) -> bool:
        """按本轮基准备库成功后才启动进程。

        返回 False 表示备库失败，测试未启动；失败原因写入
        ``meta["provision"]`` 并落盘，供续跑重试与报告展示。
        """
        baseline_id = meta.get("baseline_id")
        round_dir = self.store.round_dir(round_id)
        attempt: dict[str, Any] = {
            "seq": seq,
            "kind": kind,
            "baseline_id": baseline_id,
            "attempted_at": utc_now(),
        }
        try:
            if not baseline_id:
                raise ProvisionError("轮次没有记录基准号，无法备库")
            provisioned = self.baselines.provision(
                round_id, seq, round_dir, baseline_id
            )
        except ProvisionError as exc:
            reason = str(exc)
            attempt.update(status="failed", reason=reason)
            meta["state"] = "provision_failed"
            meta["provision"] = attempt
            meta["provisions"] = [*meta.get("provisions", []), attempt]
            self.store.save_round(round_id, meta)
            self.store.append_event(
                round_id,
                {
                    "event": "provision_failed",
                    "seq": seq,
                    "baseline_id": baseline_id,
                    "reason": reason,
                },
            )
            return False

        # 备库成功后才计为一次真实启动；之前失败尝试不虚增累计进程数
        meta["process_count"] = seq
        attempt.update(status="ready", db_path=provisioned["db_path"])
        meta["state"] = "running"
        meta["provision"] = attempt
        meta["provisions"] = [*meta.get("provisions", []), attempt]
        self.store.save_round(round_id, meta)
        self.store.append_event(
            round_id,
            {
                "event": "provision_ready",
                "seq": seq,
                "baseline_id": baseline_id,
                "db_path": provisioned["db_path"],
                "order_count": provisioned["order_count"],
            },
        )

        seeded_config = self._write_round_config(
            round_id, seq, provisioned["db_path"]
        )
        self._spawn(
            round_id,
            seq=seq,
            node_ids=node_ids,
            kind=kind,
            meta=meta,
            round_config=seeded_config,
        )
        return True
    def _write_round_config(
        self, round_id: str, seq: int, db_path: str
    ) -> str:
        """为本次执行写一份独立的运行配置（含本轮独占库路径）。"""
        path = self.store.round_dir(round_id) / config.ROUND_CONFIG_FILE.format(
            seq=seq
        )
        path.write_text(
            json.dumps(
                {"round_id": round_id, "seq": seq, "db_path": db_path},
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        return str(path)

    def _pytest_cmd(
        self,
        round_id: str,
        seq: int,
        node_ids: list[str],
        collect: bool,
        capfd: str | None = None,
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
        if capfd:
            # 让插件把迁移后的库内容快照写到轮次目录，报告可核对“真实改表”
            cmd.append(f"--capfd={capfd}")
        if collect:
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
        round_config: str | None = None,
    ) -> None:
        env = dict(os.environ)
        env["PYTHONPATH"] = (
            str(config.REGRESSION_DIR)
            + os.pathsep
            + env.get("PYTHONPATH", "")
        )
        if round_config:
            # 子进程通过环境变量拿到本次执行独占的样例库路径
            env[config.ROUND_CONFIG_ENV] = round_config
        log_path = self.store.round_dir(round_id) / f"pytest-{seq}.log"
        db_snapshot = self.store.round_dir(round_id) / f"db-after-{seq}.json"
        log_fh = log_path.open("w", encoding="utf-8")
        proc = subprocess.Popen(
            self._pytest_cmd(
                round_id, seq, node_ids, collect=False, capfd=str(db_snapshot)
            ),
            cwd=config.REGRESSION_DIR,
            env=env,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,  # 独立进程组，整组终止
        )
        handle = ProcessHandle(round_id, seq, proc, node_ids, kind)
        handle.db_snapshot_path = db_snapshot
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
            snapshot_path = getattr(handle, "db_snapshot_path", None)
            if snapshot_path is not None and Path(snapshot_path).exists():
                try:
                    meta["last_process"]["db_snapshot"] = json.loads(
                        Path(snapshot_path).read_text(encoding="utf-8")
                    )
                except Exception:  # noqa: BLE001 - 快照只是附加信息
                    meta["last_process"]["db_snapshot"] = None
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
