from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from pathlib import Path
from typing import List, Optional

import aio_pika
from aio_pika import ExchangeType, Message
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from app.chunker import (
    materialize_chunks_to_job,
    plan_chunk_segments,
    read_wav_base64,
)
from app.config import settings
from app.jobs import JobRegistry
from app.merge import merge_overlap_delta
from app.refine import format_sse, refine_stream

log = logging.getLogger(__name__)

EXCHANGE = "stt.exchange"
TASK_KEY = "task"
RESULT_KEY = "result"
TASK_QUEUE = "stt.tasks"
RESULT_QUEUE = "stt.results"

_UPLOAD_READ_CHUNK = 8 * 1024 * 1024


async def _stream_upload_to_disk(upload: UploadFile, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("wb") as f:
        while True:
            chunk = await upload.read(_UPLOAD_READ_CHUNK)
            if not chunk:
                break
            f.write(chunk)


app = FastAPI(title="STT API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

registry = JobRegistry()
_rabbit_connection: Optional[aio_pika.RobustConnection] = None
_task_exchange: Optional[aio_pika.Exchange] = None


async def on_result_message(message: aio_pika.IncomingMessage) -> None:
    async with message.process():
        try:
            data = json.loads(message.body.decode("utf-8"))
            await registry.add_chunk_result(
                data["jobId"],
                int(data["chunkIndex"]),
                int(data["totalChunks"]),
                data.get("text") or "",
                data.get("status") or "partial",
                merge_overlap_delta,
            )
        except Exception:
            pass


@app.on_event("startup")
async def startup() -> None:
    global _rabbit_connection, _task_exchange
    Path(settings.temp_dir).mkdir(parents=True, exist_ok=True)
    _rabbit_connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    channel = await _rabbit_connection.channel()
    await channel.set_qos(prefetch_count=50)

    ex = await channel.declare_exchange(EXCHANGE, ExchangeType.DIRECT, durable=True)
    _task_exchange = ex

    tq = await channel.declare_queue(TASK_QUEUE, durable=True)
    await tq.bind(ex, routing_key=TASK_KEY)

    rq = await channel.declare_queue(RESULT_QUEUE, durable=True)
    await rq.bind(ex, routing_key=RESULT_KEY)

    await rq.consume(on_result_message)


@app.on_event("shutdown")
async def shutdown() -> None:
    global _rabbit_connection
    if _rabbit_connection:
        await _rabbit_connection.close()


async def publish_task(payload: dict, retries: int = 3) -> None:
    if not _task_exchange:
        raise RuntimeError("RabbitMQ hazır değil")
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    msg = Message(
        body,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    last: Optional[Exception] = None
    for _ in range(retries):
        try:
            await _task_exchange.publish(msg, routing_key=TASK_KEY)
            return
        except Exception as e:
            last = e
            await asyncio.sleep(0.4)
    raise last or RuntimeError("publish failed")


async def background_publish_chunks(
    job_id: str,
    tmp_path: Path,
    language: str,
    duration: float,
    segments: List[float],
) -> None:
    total = len(segments)
    try:
        await materialize_chunks_to_job(
            str(tmp_path),
            job_id,
            settings.max_chunk_duration,
            duration,
            segments,
        )
        base = Path(settings.temp_dir) / job_id
        for i in range(total):
            wav_path = base / f"chunk_{i:05d}.wav"
            if not wav_path.exists():
                await registry.set_job_error(
                    job_id, f"Chunk üretilemedi: {i}", total
                )
                return
            b64 = read_wav_base64(str(wav_path))
            payload = {
                "jobId": job_id,
                "chunkIndex": i,
                "totalChunks": total,
                "audioData": b64,
                "language": language,
            }
            await publish_task(payload)
    except Exception as e:
        log.exception("background_publish_chunks")
        await registry.set_job_error(job_id, str(e)[:500], total)
    finally:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass


@app.post("/upload")
async def upload(
    file: UploadFile = File(...),
    language: str = Form("tr"),
):
    suffix = Path(file.filename or "audio").suffix or ".bin"
    tmp_path = Path(settings.temp_dir) / f"up_{os.urandom(8).hex()}{suffix}"
    try:
        await _stream_upload_to_disk(file, tmp_path)
        duration, segments = plan_chunk_segments(
            str(tmp_path),
            settings.max_chunk_duration,
            settings.chunk_overlap_seconds,
        )
        total = len(segments)
        if total == 0:
            tmp_path.unlink(missing_ok=True)
            raise HTTPException(400, "Ses süresi okunamadı veya dosya boş")

        job_id = str(uuid.uuid4())
        await registry.create(job_id, total)
        st = await registry.get(job_id)
        if st:
            await st.emit_queued(
                "Ses parçalanıyor ve kuyruğa ekleniyor. "
                "İlk metin, worker sırayı işledikten sonra gelir (CPU’da birkaç dakika sürebilir)."
            )
        asyncio.create_task(
            background_publish_chunks(
                job_id, tmp_path, language, duration, segments
            )
        )
        return {"jobId": job_id}
    except HTTPException:
        raise
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


@app.get("/stream/{job_id}")
async def stream(job_id: str):
    st = await registry.get(job_id)
    if not st:
        raise HTTPException(404, "job bulunamadı")

    async def gen():
        q = st.register_listener()
        try:
            while True:
                line = await q.get()
                yield line
                if not line.startswith("data: "):
                    continue
                try:
                    payload = json.loads(line[6:].strip())
                    if payload.get("status") in ("completed", "error"):
                        break
                except json.JSONDecodeError:
                    continue
        finally:
            st.unregister_listener(q)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


class RefineRequest(BaseModel):
    text: str
    mode: str = "paragraph"


@app.post("/refine")
async def refine(req: RefineRequest):
    mode = req.mode if req.mode in ("sentence", "paragraph") else "paragraph"

    async def gen():
        async for ev in refine_stream(req.text, mode):  # type: ignore[arg-type]
            yield format_sse(ev)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/health")
async def health():
    return {"ok": True}
