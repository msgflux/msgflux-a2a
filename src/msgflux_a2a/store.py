"""SQLite task store for the A2A extension."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from threading import RLock

import msgspec

from msgflux_a2a.types import Task


class TaskRecord(msgspec.Struct, frozen=True):
    task: Task
    thread_id: str
    run_id: str
    request_id: str
    updated_at: float


class SQLiteTaskStore:
    """Persist A2A task snapshots and msgflux run mappings in SQLite."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        expanded = str(path)
        if expanded != ":memory:":
            expanded = str(Path(expanded).expanduser())
        self.path = expanded
        self._lock = RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA busy_timeout=30000")
        self._connection.execute("PRAGMA foreign_keys=ON")
        with self._connection:
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS a2a_tasks (
                task_id TEXT PRIMARY KEY,
                context_id TEXT NOT NULL,
                thread_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                request_id TEXT NOT NULL,
                status TEXT NOT NULL,
                task_json TEXT NOT NULL,
                updated_at REAL NOT NULL
                )"""
            )
            self._connection.execute(
                """CREATE INDEX IF NOT EXISTS a2a_tasks_request
                ON a2a_tasks(thread_id, request_id)"""
            )
            self._connection.execute(
                """CREATE INDEX IF NOT EXISTS a2a_tasks_context
                ON a2a_tasks(context_id, updated_at DESC)"""
            )
        self._closed = False

    def save(
        self,
        task: Task,
        *,
        thread_id: str,
        run_id: str,
        request_id: str,
    ) -> TaskRecord:
        now = time.time()
        payload = msgspec.json.encode(task).decode("utf-8")
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT INTO a2a_tasks
                (task_id, context_id, thread_id, run_id, request_id, status,
                 task_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    context_id=excluded.context_id,
                    status=excluded.status,
                    task_json=excluded.task_json,
                    updated_at=excluded.updated_at""",
                (
                    task.id,
                    task.context_id,
                    thread_id,
                    run_id,
                    request_id,
                    task.status.state,
                    payload,
                    now,
                ),
            )
        return TaskRecord(task, thread_id, run_id, request_id, now)

    def update(self, task: Task) -> TaskRecord:
        with self._lock:
            row = self._connection.execute(
                "SELECT thread_id, run_id, request_id FROM a2a_tasks WHERE task_id=?",
                (task.id,),
            ).fetchone()
            if row is None:
                raise KeyError(task.id)
        return self.save(
            task,
            thread_id=row[0],
            run_id=row[1],
            request_id=row[2],
        )

    def _record(self, row: sqlite3.Row) -> TaskRecord:
        task = msgspec.json.decode(row["task_json"], type=Task)
        return TaskRecord(
            task,
            row["thread_id"],
            row["run_id"],
            row["request_id"],
            row["updated_at"],
        )

    def get(self, task_id: str) -> TaskRecord | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM a2a_tasks WHERE task_id=?", (task_id,)
            ).fetchone()
        return self._record(row) if row is not None else None

    def get_by_request(self, thread_id: str, request_id: str) -> TaskRecord | None:
        with self._lock:
            row = self._connection.execute(
                """SELECT * FROM a2a_tasks
                WHERE thread_id=? AND request_id=?""",
                (thread_id, request_id),
            ).fetchone()
        return self._record(row) if row is not None else None

    def list_records(self) -> list[TaskRecord]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM a2a_tasks ORDER BY updated_at DESC, task_id"
            ).fetchall()
        return [self._record(row) for row in rows]

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with self._lock:
            self._connection.close()


__all__ = ["SQLiteTaskStore", "TaskRecord"]
