import asyncio
import os
import subprocess
import uuid
from pathlib import Path
from typing import List, Tuple

from app.config import settings


def _ffprobe_duration(path: str) -> float:
    r = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            path,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return float(r.stdout.strip())


def _extract_wav_segment(
    src: str, start_sec: float, duration_sec: float, out_path: str
) -> None:
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            src,
            "-ss",
            str(start_sec),
            "-t",
            str(duration_sec),
            "-acodec",
            "pcm_s16le",
            "-ar",
            "16000",
            "-ac",
            "1",
            "-f",
            "wav",
            out_path,
        ],
        capture_output=True,
        check=True,
    )


def compute_chunk_starts(
    total_duration: float, chunk_len: float, overlap: float
) -> List[float]:
    step = max(chunk_len - overlap, 0.1)
    starts: List[float] = []
    t = 0.0
    while t < total_duration - 1e-6:
        starts.append(t)
        t += step
        if len(starts) > 50000:
            break
    return starts


def plan_chunk_segments(
    file_path: str, chunk_duration: float, overlap: float
) -> Tuple[float, List[float]]:
    """
    ffprobe + kesim planı. Üretilecek her WAV için başlangıç saniyesi (sıralı, aralıksız indeks).
    """
    duration = _ffprobe_duration(file_path)
    raw_starts = compute_chunk_starts(duration, chunk_duration, overlap)
    valid_starts: List[float] = []
    for s in raw_starts:
        if duration - s <= 0.01:
            break
        valid_starts.append(s)
    if not valid_starts:
        valid_starts = [0.0]

    segments: List[float] = []
    for start in valid_starts:
        remain = duration - start
        seg_len = min(chunk_duration, remain)
        if seg_len <= 0.05:
            continue
        segments.append(start)
    if not segments:
        segments = [0.0]
    return duration, segments


async def materialize_chunks_to_job(
    file_path: str,
    job_id: str,
    chunk_duration: float,
    duration: float,
    segment_starts: List[float],
) -> int:
    """WAV parçalarını üretir; dönüş: parça sayısı."""
    base = Path(settings.temp_dir) / job_id
    await asyncio.to_thread(base.mkdir, parents=True, exist_ok=True)
    for i, start in enumerate(segment_starts):
        remain = duration - start
        seg_len = min(chunk_duration, remain)
        out_wav = base / f"chunk_{i:05d}.wav"
        await asyncio.to_thread(
            _extract_wav_segment, file_path, start, seg_len, str(out_wav)
        )
    return len(segment_starts)


def read_wav_base64(path: str) -> str:
    import base64

    with open(path, "rb") as f:
        return base64.standard_b64encode(f.read()).decode("ascii")


__all__ = [
    "plan_chunk_segments",
    "materialize_chunks_to_job",
    "read_wav_base64",
    "compute_chunk_starts",
    "_ffprobe_duration",
]
