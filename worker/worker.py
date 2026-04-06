import base64
import json
import os
import tempfile
import time

import pika
from faster_whisper import WhisperModel

EXCHANGE = "stt.exchange"
TASK_KEY = "task"
RESULT_KEY = "result"
TASK_QUEUE = "stt.tasks"

_rabbit_url = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
_model_name = os.environ.get("WHISPER_MODEL", "medium")
_device = os.environ.get("WHISPER_DEVICE", "cpu")
_lang = os.environ.get("WHISPER_LANGUAGE", "tr")

_model: WhisperModel | None = None


def get_model() -> WhisperModel:
    global _model
    if _model is None:
        _model = WhisperModel(_model_name, device=_device, compute_type="int8")
    return _model


def transcribe_wav(path: str, language: str) -> str:
    model = get_model()
    segments, _ = model.transcribe(
        path,
        language=language if language else None,
        vad_filter=True,
    )
    parts: list[str] = []
    for seg in segments:
        parts.append(seg.text.strip())
    return " ".join(parts).strip()


def publish_result(
    ch: pika.channel.Channel,
    payload: dict,
) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    ch.basic_publish(
        exchange=EXCHANGE,
        routing_key=RESULT_KEY,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
        ),
    )


def handle_message(ch: pika.channel.Channel, method, _props, body: bytes) -> None:
    try:
        data = json.loads(body.decode("utf-8"))
        job_id = data["jobId"]
        chunk_index = int(data["chunkIndex"])
        total_chunks = int(data["totalChunks"])
        language = data.get("language") or _lang
        raw = base64.standard_b64decode(data["audioData"])

        with tempfile.NamedTemporaryFile(suffix=".wav", delete=True) as tmp:
            tmp.write(raw)
            tmp.flush()
            text = transcribe_wav(tmp.name, language)

        last = chunk_index >= total_chunks - 1
        status = "completed" if last else "partial"
        publish_result(
            ch,
            {
                "jobId": job_id,
                "chunkIndex": chunk_index,
                "totalChunks": total_chunks,
                "text": text,
                "status": status,
            },
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        err = str(e)[:800]
        try:
            data = json.loads(body.decode("utf-8"))
            publish_result(
                ch,
                {
                    "jobId": data.get("jobId", ""),
                    "chunkIndex": int(data.get("chunkIndex", -1)),
                    "totalChunks": int(data.get("totalChunks", 0)),
                    "text": err,
                    "status": "error",
                },
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def main() -> None:
    params = pika.URLParameters(_rabbit_url)
    while True:
        try:
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="direct", durable=True)
            ch.queue_declare(queue=TASK_QUEUE, durable=True)
            ch.queue_bind(
                exchange=EXCHANGE, queue=TASK_QUEUE, routing_key=TASK_KEY
            )
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(TASK_QUEUE, handle_message)
            print("Worker hazır, stt.tasks dinleniyor…", flush=True)
            ch.start_consuming()
        except Exception as e:
            print("RabbitMQ bağlantı hatası, 3 sn sonra tekrar…", e, flush=True)
            time.sleep(3)


if __name__ == "__main__":
    main()
