"""SQLite task store for the A2A extension."""

from __future__ import annotations

import hashlib
import sqlite3
import time
from pathlib import Path
from threading import RLock

import msgspec
from msgflux._private.sqlite import execute_guarded_write, prepare_sqlite_file
from msgflux.utils.time import parse_utc_timestamp

from msgflux_a2a.protocols.a2a.principals import SERVICE_PRINCIPAL
from msgflux_a2a.protocols.a2a.types import Task

_CREATE_TABLES = """\
CREATE TABLE IF NOT EXISTS a2a_tasks (
    task_id TEXT PRIMARY KEY,
    context_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    status TEXT NOT NULL,
    task_json TEXT NOT NULL,
    request_hash TEXT NOT NULL DEFAULT '',
    principal TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS a2a_tasks_request
    ON a2a_tasks(thread_id, request_id);
CREATE INDEX IF NOT EXISTS a2a_tasks_request_id
    ON a2a_tasks(request_id);
CREATE INDEX IF NOT EXISTS a2a_tasks_context
    ON a2a_tasks(context_id, updated_at DESC);
CREATE TABLE IF NOT EXISTS a2a_contexts (
    context_id TEXT PRIMARY KEY,
    principal TEXT NOT NULL,
    updated_at REAL NOT NULL
);
"""

_SAVE_TASK = """\
INSERT INTO a2a_tasks
    (task_id, context_id, thread_id, run_id, request_id, status,
     task_json, request_hash, principal, updated_at)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE ?1 IS NOT NULL
ON CONFLICT(task_id) DO UPDATE SET
    context_id=excluded.context_id,
    thread_id=excluded.thread_id,
    run_id=excluded.run_id,
    request_id=excluded.request_id,
    status=excluded.status,
    task_json=excluded.task_json,
    request_hash=CASE
        WHEN excluded.request_hash != '' THEN excluded.request_hash
        ELSE a2a_tasks.request_hash
    END,
    principal=CASE
        WHEN a2a_tasks.principal = '' THEN excluded.principal
        ELSE a2a_tasks.principal
    END,
    updated_at=excluded.updated_at
"""


def request_text_hash(text: str) -> str:
    """Hash an A2A request input for idempotency checks."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class TaskRecord(msgspec.Struct, frozen=True):
    task: Task
    thread_id: str
    run_id: str
    request_id: str
    updated_at: float
    request_hash: str = ""
    principal: str = ""


class SQLiteTaskStore:
    """Persist A2A task snapshots and msgflux run mappings in SQLite."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        expanded = str(path)
        if expanded != ":memory:":
            expanded = str(Path(expanded).expanduser())
            Path(expanded).parent.mkdir(parents=True, exist_ok=True)
            prepare_sqlite_file(expanded)
        self.path = expanded
        self._lock = RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        try:
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout=30000")
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA foreign_keys=ON")
            self._connection.executescript(_CREATE_TABLES)
            columns = {
                row["name"]
                for row in self._connection.execute("PRAGMA table_info(a2a_tasks)")
            }
            if "request_hash" not in columns:
                self._connection.execute(
                    "ALTER TABLE a2a_tasks ADD COLUMN "
                    "request_hash TEXT NOT NULL DEFAULT ''"
                )
            if "principal" not in columns:
                self._connection.execute(
                    "ALTER TABLE a2a_tasks ADD COLUMN "
                    "principal TEXT NOT NULL DEFAULT ''"
                )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS a2a_tasks_principal "
                "ON a2a_tasks(principal, updated_at DESC)"
            )
            # Tasks written before per-harness auth belonged to the administrative
            # service token route, whose core identity id is SERVICE_PRINCIPAL.
            self._connection.execute(
                "UPDATE a2a_tasks SET principal=? WHERE principal=''",
                (SERVICE_PRINCIPAL,),
            )
            self._connection.execute(
                "UPDATE a2a_contexts SET principal=? WHERE principal=''",
                (SERVICE_PRINCIPAL,),
            )
            self._connection.commit()
        except BaseException:
            self._connection.close()
            raise
        self._closed = False

    def _save_locked(
        self,
        task: Task,
        *,
        thread_id: str,
        run_id: str,
        request_id: str,
        request_text: str | None = None,
        principal: str = "",
    ) -> TaskRecord:
        updated_at = parse_utc_timestamp(task.status.timestamp)
        if updated_at is None:
            updated_at = time.time()
        payload = msgspec.json.encode(task).decode("utf-8")
        request_hash = (
            request_text_hash(request_text) if request_text is not None else ""
        )
        with self._connection:
            execute_guarded_write(
                self._connection,
                _SAVE_TASK,
                (
                    task.id,
                    task.context_id,
                    thread_id,
                    run_id,
                    request_id,
                    task.status.state,
                    payload,
                    request_hash,
                    principal,
                    updated_at,
                ),
                payload_chars=len(payload),
            )
        row = self._connection.execute(
            "SELECT request_hash, principal FROM a2a_tasks WHERE task_id=?",
            (task.id,),
        ).fetchone()
        if row is not None:
            if not request_hash:
                request_hash = row["request_hash"]
            principal = row["principal"]
        return TaskRecord(
            task,
            thread_id,
            run_id,
            request_id,
            updated_at,
            request_hash,
            principal,
        )

    def save(
        self,
        task: Task,
        *,
        thread_id: str,
        run_id: str,
        request_id: str,
        request_text: str | None = None,
        principal: str = "",
    ) -> TaskRecord:
        with self._lock:
            return self._save_locked(
                task,
                thread_id=thread_id,
                run_id=run_id,
                request_id=request_id,
                request_text=request_text,
                principal=principal,
            )

    def update(self, task: Task) -> TaskRecord:
        with self._lock:
            row = self._connection.execute(
                "SELECT thread_id, run_id, request_id, principal "
                "FROM a2a_tasks WHERE task_id=?",
                (task.id,),
            ).fetchone()
            if row is None:
                raise KeyError(task.id)
            return self._save_locked(
                task,
                thread_id=row[0],
                run_id=row[1],
                request_id=row[2],
                principal=row[3],
            )

    def claim_context(self, context_id: str, principal: str) -> bool:
        """Claim a context for one principal, preserving legacy task owners."""
        now = time.time()
        with self._lock:
            row = self._connection.execute(
                "SELECT principal FROM a2a_contexts WHERE context_id=?",
                (context_id,),
            ).fetchone()
            if row is not None:
                return row["principal"] == principal
            conflict = self._connection.execute(
                "SELECT 1 FROM a2a_tasks WHERE context_id=? AND principal<>? LIMIT 1",
                (context_id, principal),
            ).fetchone()
            if conflict is not None:
                return False
            with self._connection:
                self._connection.execute(
                    "INSERT OR IGNORE INTO a2a_contexts "
                    "(context_id, principal, updated_at) VALUES (?, ?, ?)",
                    (context_id, principal, now),
                )
            row = self._connection.execute(
                "SELECT principal FROM a2a_contexts WHERE context_id=?",
                (context_id,),
            ).fetchone()
        return row is not None and row["principal"] == principal

    def _record(self, row: sqlite3.Row) -> TaskRecord:
        task = msgspec.json.decode(row["task_json"], type=Task)
        return TaskRecord(
            task,
            row["thread_id"],
            row["run_id"],
            row["request_id"],
            row["updated_at"],
            row["request_hash"],
            row["principal"],
        )

    def get(self, task_id: str, *, principal: str | None = None) -> TaskRecord | None:
        with self._lock:
            if principal is None:
                row = self._connection.execute(
                    "SELECT * FROM a2a_tasks WHERE task_id=?", (task_id,)
                ).fetchone()
            else:
                row = self._connection.execute(
                    "SELECT * FROM a2a_tasks WHERE task_id=? AND principal=?",
                    (task_id, principal),
                ).fetchone()
        return self._record(row) if row is not None else None

    def get_by_request(
        self,
        thread_id: str,
        request_id: str,
        *,
        principal: str | None = None,
    ) -> TaskRecord | None:
        with self._lock:
            if principal is None:
                row = self._connection.execute(
                    """SELECT * FROM a2a_tasks
                    WHERE thread_id=? AND request_id=?""",
                    (thread_id, request_id),
                ).fetchone()
            else:
                row = self._connection.execute(
                    """SELECT * FROM a2a_tasks
                    WHERE thread_id=? AND request_id=? AND principal=?""",
                    (thread_id, request_id, principal),
                ).fetchone()
        return self._record(row) if row is not None else None

    def get_by_request_id(
        self,
        request_id: str,
        *,
        principal: str | None = None,
    ) -> TaskRecord | None:
        with self._lock:
            if principal is None:
                row = self._connection.execute(
                    """SELECT * FROM a2a_tasks
                    WHERE request_id=?
                    ORDER BY updated_at DESC, task_id
                    LIMIT 1""",
                    (request_id,),
                ).fetchone()
            else:
                row = self._connection.execute(
                    """SELECT * FROM a2a_tasks
                    WHERE request_id=? AND principal=?
                    ORDER BY updated_at DESC, task_id
                    LIMIT 1""",
                    (request_id, principal),
                ).fetchone()
        return self._record(row) if row is not None else None

    def list_records(self, *, principal: str | None = None) -> list[TaskRecord]:
        with self._lock:
            if principal is None:
                rows = self._connection.execute(
                    "SELECT * FROM a2a_tasks ORDER BY updated_at DESC, task_id"
                ).fetchall()
            else:
                rows = self._connection.execute(
                    """SELECT * FROM a2a_tasks
                    WHERE principal=?
                    ORDER BY updated_at DESC, task_id""",
                    (principal,),
                ).fetchall()
        return [self._record(row) for row in rows]

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._connection.close()


__all__ = ["SQLiteTaskStore", "TaskRecord", "request_text_hash"]
