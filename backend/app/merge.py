"""Komşu chunk metinlerinde kelime düzeyinde örtüşme kırpması."""


def merge_overlap_delta(accumulated: str, next_raw: str) -> str:
    if not next_raw or not next_raw.strip():
        return ""
    nxt = next_raw.strip()
    if not accumulated or not accumulated.strip():
        return nxt
    a = accumulated.strip().split()
    b = nxt.split()
    if not b:
        return ""
    max_k = min(len(a), len(b))
    for k in range(max_k, 0, -1):
        if a[-k:] == b[:k]:
            tail = " ".join(b[k:])
            return f" {tail}" if tail else ""
    return f" {nxt}"
