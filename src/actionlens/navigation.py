"""Literal search over verified byte streams. Cursors are UTF-8 byte offsets."""

from __future__ import annotations

from .artifacts import ArtifactAccessDenied
from .redaction import redact_value


def require_projection(ref):
    # A query result, its absence and its timing can all reveal raw content.
    if (
        ref.source_tool
        and ref.redacted
        and ref.confidentiality.get("raw_mode") != "redact_then_store"
    ):
        raise ArtifactAccessDenied(
            "raw protected content requires a redacted projection"
        )


def visible(lens, ref, ctx, text):
    if ref.source_tool:
        source = lens._runtimes.get(ref.source_tool)
        if source:
            text = source.redact(text, ctx)
    return redact_value(text, patterns=[r"sk-[A-Za-z0-9_-]+", r"(?i)bearer\s+\S+"])


def search(lens, ref, ctx, needle, offset, scan_bytes, max_matches):
    require_projection(ref)
    pattern = needle.encode()
    if (
        not 0 < len(pattern) <= 65536
        or not 0 < max_matches <= 1000
        or not 0 < scan_bytes <= 65536
        or offset < 0
    ):
        raise ValueError("invalid search bounds")
    size = int(ref.confidentiality.get("plaintext_size_bytes", ref.size_bytes))
    matches = []
    tail = b""
    position = offset
    resume = offset
    for data in lens.artifact_store.iter_bytes(
        ref, context=ctx.model_dump(mode="json"), offset=offset
    ):
        for start in range(0, len(data), scan_bytes):
            part = data[start : start + scan_bytes]
            window = tail + part
            base = position - len(tail)
            position += len(part)
            while len(matches) < max_matches:
                found = window.find(pattern, max(0, resume - base))
                if found < 0:
                    break
                left = window.rfind(b"\n", 0, found) + 1
                right = window.find(b"\n", found + len(pattern))
                line = window[
                    max(left, found - 256) : min(
                        len(window) if right < 0 else right, found + len(pattern) + 256
                    )
                ]
                matches.append(
                    {
                        "offset": base + found,
                        "line": visible(lens, ref, ctx, line.decode(errors="replace")),
                    }
                )
                resume = base + found + len(pattern)
            if len(matches) == max_matches:
                break
            tail = window[-max(256, len(pattern) - 1) :]
            resume = max(resume, position - len(pattern) + 1)
        if len(matches) == max_matches:
            break
    cursor = resume if len(matches) == max_matches else position
    eof = cursor >= size
    return {
        "artifact_id": ref.artifact_id,
        "offset": offset,
        "needle": visible(lens, ref, ctx, needle),
        "matches": matches,
        "next_offset": cursor,
        "next_cursor": None if eof else str(cursor),
        "eof": eof,
        "scanned_bytes": cursor - offset,
        "bytes": cursor - offset,
        "matches_truncated": not eof,
        "inherited_label": ref.label.model_dump(mode="json"),
    }
