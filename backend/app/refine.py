import json
import re
from typing import AsyncIterator, List, Literal

import httpx

from app.config import settings

Mode = Literal["sentence", "paragraph"]


def split_text(text: str, mode: Mode) -> List[str]:
    t = text.strip()
    if not t:
        return []
    if mode == "paragraph":
        parts = [p.strip() for p in re.split(r"\n\s*\n", t) if p.strip()]
        return parts if parts else [t]
    parts = re.split(r"(?<=[.!?…])\s+", t)
    return [p.strip() for p in parts if p.strip()]


async def refine_stream(
    full_text: str, mode: Mode
) -> AsyncIterator[dict]:
    if not settings.openai_api_key:
        yield {
            "segmentIndex": 0,
            "totalSegments": 1,
            "text": "",
            "status": "error",
            "message": "OPENAI_API_KEY tanımlı değil; metin düzeltme devre dışı.",
        }
        return

    segments = split_text(full_text, mode)
    total = len(segments) or 1
    if not segments:
        yield {
            "segmentIndex": 0,
            "totalSegments": 0,
            "text": "",
            "status": "completed",
        }
        return

    url = f"{settings.openai_base_url.rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {settings.openai_api_key}",
        "Content-Type": "application/json",
    }

    for i, seg in enumerate(segments):
        body = {
            "model": settings.refine_model,
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "Sen bir metin düzenleyicisisin. Verilen Türkçe metni "
                        "anlamını koruyarak düzelt: tekrarları ve anlamsız "
                        "kırıntıları gider, noktalama ve akışı iyileştir. "
                        "Sadece düzeltilmiş metni döndür; açıklama ekleme."
                    ),
                },
                {"role": "user", "content": seg},
            ],
            "temperature": 0.3,
        }
        async with httpx.AsyncClient(timeout=120.0) as client:
            r = await client.post(url, headers=headers, json=body)
            if r.status_code >= 400:
                yield {
                    "segmentIndex": i,
                    "totalSegments": total,
                    "text": "",
                    "status": "error",
                    "message": r.text[:500],
                }
                return
            data = r.json()
            try:
                out = data["choices"][0]["message"]["content"].strip()
            except (KeyError, IndexError):
                out = seg
        st = "partial" if i < len(segments) - 1 else "completed"
        yield {
            "segmentIndex": i,
            "totalSegments": total,
            "text": out,
            "status": st,
        }


def format_sse(obj: dict) -> str:
    return f"data: {json.dumps(obj, ensure_ascii=False)}\n\n"
