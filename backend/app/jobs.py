from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional


@dataclass
class JobState:
    job_id: str
    total_chunks: int
    raw_chunks: Dict[int, str] = field(default_factory=dict)
    next_expected: int = 0
    accumulated: str = ""
    finished: bool = False
    error: Optional[str] = None
    event_queues: List[asyncio.Queue] = field(default_factory=list)
    history: List[str] = field(default_factory=list)

    def register_listener(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self.event_queues.append(q)
        for line in self.history:
            q.put_nowait(line)
        return q

    def unregister_listener(self, q: asyncio.Queue) -> None:
        if q in self.event_queues:
            self.event_queues.remove(q)

    async def _broadcast(self, payload: Dict[str, Any]) -> None:
        payload = {**payload, "jobId": self.job_id}
        data = f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
        self.history.append(data)
        for q in list(self.event_queues):
            await q.put(data)

    async def emit_queued(self, message: str) -> None:
        await self._broadcast(
            {
                "chunkIndex": -1,
                "totalChunks": self.total_chunks,
                "text": "",
                "status": "queued",
                "message": message,
            }
        )

    async def try_flush(self, merge_fn: Callable[[str, str], str]) -> None:
        while self.next_expected < self.total_chunks:
            if self.next_expected not in self.raw_chunks:
                return
            raw = self.raw_chunks.pop(self.next_expected)
            delta = merge_fn(self.accumulated, raw)
            self.accumulated += delta
            is_last = self.next_expected == self.total_chunks - 1
            status = "completed" if is_last else "partial"
            await self._broadcast(
                {
                    "chunkIndex": self.next_expected,
                    "totalChunks": self.total_chunks,
                    "text": delta,
                    "status": status,
                }
            )
            self.next_expected += 1
            if is_last:
                self.finished = True


class JobRegistry:
    def __init__(self) -> None:
        self.jobs: Dict[str, JobState] = {}
        self.lock = asyncio.Lock()

    async def create(self, job_id: str, total_chunks: int) -> JobState:
        async with self.lock:
            st = JobState(job_id=job_id, total_chunks=total_chunks)
            self.jobs[job_id] = st
            return st

    async def get(self, job_id: str) -> Optional[JobState]:
        async with self.lock:
            return self.jobs.get(job_id)

    async def add_chunk_result(
        self,
        job_id: str,
        chunk_index: int,
        total_chunks: int,
        text: str,
        status: str,
        merge_fn: Callable[[str, str], str],
    ) -> None:
        async with self.lock:
            st = self.jobs.get(job_id)
            if st is None:
                st = JobState(job_id=job_id, total_chunks=total_chunks)
                self.jobs[job_id] = st
            if st.finished:
                return
            if status == "error":
                st.error = text or "İşleme hatası"
                st.finished = True
                await st._broadcast(
                    {
                        "chunkIndex": chunk_index,
                        "totalChunks": total_chunks,
                        "text": "",
                        "status": "error",
                        "message": st.error,
                    }
                )
                return
            st.raw_chunks[chunk_index] = text
            await st.try_flush(merge_fn)

    async def set_job_error(self, job_id: str, message: str, total_chunks: int = 0) -> None:
        async with self.lock:
            st = self.jobs.get(job_id)
            if not st:
                st = JobState(job_id=job_id, total_chunks=total_chunks)
                self.jobs[job_id] = st
            st.error = message
            st.finished = True
            await st._broadcast(
                {
                    "chunkIndex": -1,
                    "totalChunks": st.total_chunks,
                    "text": "",
                    "status": "error",
                    "message": message,
                }
            )
