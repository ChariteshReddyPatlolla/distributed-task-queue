"""Asynchronous batched PostgreSQL persistence for accepted jobs."""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional
import uuid

from sqlalchemy.dialects.postgresql import insert as pg_insert
import structlog

from services.common.db import get_session_context
from services.common.models import Job

logger = structlog.get_logger("job_persister")


class AsyncJobPersister:
    """Buffers newly queued jobs and persists them to PostgreSQL in batches."""

    def __init__(
        self,
        batch_size: int = 100,
        flush_interval_sec: float = 0.02,
        max_queue_size: int = 50000,
    ):
        self.batch_size = batch_size
        self.flush_interval_sec = flush_interval_sec
        self.max_queue_size = max_queue_size
        self._queue: Optional[asyncio.Queue[Dict[str, Any]]] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._task: Optional[asyncio.Task[None]] = None
        self._running = False

    def _ensure_started(self) -> asyncio.Queue[Dict[str, Any]]:
        loop = asyncio.get_running_loop()
        if self._queue is None or self._loop is not loop:
            self._queue = asyncio.Queue(maxsize=self.max_queue_size)
            self._loop = loop
            self._running = True
            self._task = loop.create_task(self._flush_loop())
        elif self._task is None or self._task.done():
            self._running = True
            self._task = loop.create_task(self._flush_loop())
        return self._queue

    async def start(self) -> None:
        self._ensure_started()

    def enqueue(self, job_record: Dict[str, Any]) -> None:
        queue = self._ensure_started()
        try:
            queue.put_nowait(job_record)
        except asyncio.QueueFull:
            asyncio.create_task(queue.put(job_record))

    def _to_row(self, item: Dict[str, Any]) -> Dict[str, Any]:
        created_at = item["created_at"]
        if isinstance(created_at, str):
            created_at = datetime.fromisoformat(created_at)
        return {
            "id": uuid.UUID(item["id"]) if isinstance(item["id"], str) else item["id"],
            "idempotency_key": item.get("idempotency_key"),
            "client_id": item["client_id"],
            "task_type": item["task_type"],
            "payload": item["payload"],
            "priority": item["priority"],
            "status": item.get("status", "QUEUED"),
            "attempt": item.get("attempt", 0),
            "max_retries": item["max_retries"],
            "created_at": created_at,
            "updated_at": created_at,
        }

    async def _persist_batch(self, batch: List[Dict[str, Any]]) -> None:
        if not batch:
            return
        rows = [self._to_row(item) for item in batch]
        try:
            async with get_session_context() as session:
                stmt = pg_insert(Job).values(rows).on_conflict_do_nothing()
                await session.execute(stmt)
        except Exception as exc:
            logger.error("job_batch_persist_failed", batch_size=len(batch), error=str(exc))
            for row in rows:
                try:
                    async with get_session_context() as session:
                        stmt = pg_insert(Job).values([row]).on_conflict_do_nothing()
                        await session.execute(stmt)
                except Exception as row_exc:
                    logger.error(
                        "job_single_persist_failed",
                        job_id=str(row["id"]),
                        error=str(row_exc),
                    )

    async def _flush_loop(self) -> None:
        assert self._queue is not None
        while self._running or not self._queue.empty():
            batch: List[Dict[str, Any]] = []
            try:
                first = await asyncio.wait_for(
                    self._queue.get(), timeout=self.flush_interval_sec
                )
                batch.append(first)
                while len(batch) < self.batch_size:
                    try:
                        batch.append(self._queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
            except asyncio.TimeoutError:
                pass
            except (asyncio.CancelledError, RuntimeError):
                break

            if batch:
                try:
                    await self._persist_batch(batch)
                finally:
                    for _ in batch:
                        self._queue.task_done()

    async def flush(self) -> None:
        if self._queue is None:
            return
        batch: List[Dict[str, Any]] = []
        while not self._queue.empty():
            try:
                batch.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        for i in range(0, len(batch), self.batch_size):
            chunk = batch[i : i + self.batch_size]
            try:
                await self._persist_batch(chunk)
            finally:
                for _ in chunk:
                    self._queue.task_done()

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except asyncio.TimeoutError:
                self._task.cancel()
                try:
                    await self._task
                except asyncio.CancelledError:
                    pass
        await self.flush()
        self._task = None
        self._queue = None
        self._loop = None


job_persister = AsyncJobPersister()
