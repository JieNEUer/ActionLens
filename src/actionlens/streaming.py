"""Incremental UTF-8 and regex processing for generator results."""

from __future__ import annotations

import codecs
import json
import re
import tempfile
import time
from contextlib import contextmanager
from hashlib import sha256
from typing import Any, Protocol

from .artifacts import ArtifactPolicyError
from .projection import json_value
from .redaction import REDACTED
from .security import inspect_text


class RedactionStreamSession(Protocol):
    def feed(self, text: str, final: bool) -> str: ...


class StreamingRedactor(Protocol):
    def create_session(self, context) -> RedactionStreamSession: ...


_BLOCK = 16 * 1024
_WHOLE_TEXT_LIMIT = 256 * 1024


class _EncryptedSpool:
    """One-shot staging with independently authenticated 64 KiB records."""

    _size = 64 * 1024

    def __init__(self, file: Any) -> None:
        self._file = file
        self._cipher = None
        self._pending = bytearray()
        self._written = 0
        self._read = 0

    def write(self, payload: bytes) -> None:
        self._pending.extend(payload)
        while len(self._pending) > self._size:
            if self._cipher is None:
                try:
                    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
                except ImportError as exc:
                    raise ArtifactPolicyError(
                        "encrypted staging above 64 KiB requires actionlens[secure-staging]"
                    ) from exc
                self._cipher = AESGCM(AESGCM.generate_key(bit_length=256))
            nonce = self._written.to_bytes(12, "big")
            block = bytes(self._pending[: self._size])
            self._file.write(self._cipher.encrypt(nonce, block, None))
            del self._pending[: self._size]
            self._written += 1

    def seek(self, offset: int) -> None:
        if offset or self._read:
            raise ValueError("staging buffer can only be rewound once")
        self._file.seek(0)
        self._last = self._pending
        self._pending = bytearray()

    def read(self, size: int) -> bytes:
        if size < 0:
            raise ValueError("staging requires bounded reads")
        result = bytearray()
        while len(result) < size:
            if not self._pending:
                if self._read == self._written:
                    self._pending, self._last = self._last, bytearray()
                    if not self._pending:
                        break
                else:
                    nonce = self._read.to_bytes(12, "big")
                    data = self._file.read(self._size + 16)
                    self._pending.extend(self._cipher.decrypt(nonce, data, None))
                    self._read += 1
            take = min(size - len(result), len(self._pending))
            result.extend(self._pending[:take])
            del self._pending[:take]
        return bytes(result)


class _Window:
    """Commit only matches whose start has sufficient right context."""

    def __init__(self, expression: str):
        try:
            from re import _parser as parser
        except ImportError:  # Python 3.10
            import sre_parse as parser

        self.pattern = re.compile(expression)
        low, high = parser.parse(expression, 0).getwidth()
        # Anchors and assertions can inspect characters outside getwidth().
        if (
            not low
            or high > _BLOCK
            or any(
                token in expression
                for token in (
                    "^",
                    "$",
                    r"\A",
                    r"\Z",
                    r"\z",
                    r"\b",
                    r"\B",
                    "(?=",
                    "(?!",
                    "(?<=",
                    "(?<!",
                )
            )
        ):
            raise ValueError("requires whole-text redaction")
        self.overlap = high - 1
        self.pending = ""

    def feed(self, text: str, final: bool) -> str:
        text = self.pending + text
        end = len(text) if final else max(0, len(text) - self.overlap)
        parts = []
        start = 0
        for match in self.pattern.finditer(text):
            if match.start() >= end:
                break
            parts.extend((text[start : match.start()], REDACTED))
            start = match.end()
        parts.append(text[start:end])
        self.pending = text[max(start, end) :]
        return "".join(parts)


class StreamCollector:
    def __init__(self, runtime: Any, context: Any) -> None:
        self._runtime = runtime
        self._context = context
        self._store = runtime.lens.artifact_store
        self._store_redacted = (
            self._store.policy.raw_mode == "redact_then_store"
            or runtime.lens.output_inspector is not None
        )
        self._metadata = runtime._artifact_metadata(context)
        self._metadata["stored_redacted"] = self._store_redacted
        self._multipart = hasattr(self._store, "multipart")
        self._session = (
            runtime.lens.streaming_redactor.create_session(context)
            if runtime.lens.streaming_redactor
            else None
        )
        self._label = runtime._output_label(context)
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._tail = b""
        self._raw_hash = sha256()
        self._visible_hash = sha256()
        self._saw_binary = False
        self._saw_structured = False
        self.redacted = False
        self.chunks = 0
        self._staged_bytes = self._visible_bytes = self._written = 0
        self._deadline = (
            time.monotonic() + runtime.spec.timeout_sec
            if runtime.spec.timeout_sec is not None
            else None
        )
        self._run_key = (
            None
            if self._multipart
            else self._store._run_id_from_metadata(self._metadata)
        )
        self._whole: bytearray | None = None
        try:
            # Mirror ToolRuntime.redact's two ordered passes. A host transform
            # may depend on the entire string, so never apply it to fragments.
            if runtime.lens.redactor is not None and self._session is None:
                raise ValueError("contextual redactor")
            self._windows = [
                _Window(p) for p in runtime.spec.output.redact_patterns * 2
            ]
            if self._session:
                self._windows.insert(len(self._windows) // 2, self._session)
            if sum(getattr(w, "overlap", 0) for w in self._windows) > 4 * _BLOCK:
                raise ValueError("excessive aggregate overlap")
        except ValueError:
            if self._session:
                # Contextual host sessions must explicitly cover unsupported expressions.
                if not set(runtime.spec.output.redact_patterns) <= set(
                    getattr(self._session, "handled_patterns", ())
                ):
                    raise ArtifactPolicyError(
                        "session must cover all contextual patterns"
                    ) from None
                self._windows = [self._session]
            else:
                self._whole = bytearray()

    @contextmanager
    def buffer(self):
        # Only the final, policy-approved payload may spill in redact_then_store.
        if self._multipart:
            with self._store.multipart(self._metadata) as writer:
                yield writer
        elif self._store.encryption_provider is not None:
            with tempfile.TemporaryFile(mode="w+b") as file:
                yield _EncryptedSpool(file)
        else:
            with tempfile.SpooledTemporaryFile(max_size=_BLOCK * 4, mode="w+b") as file:
                yield file

    @property
    def tail(self) -> str:
        lines = self._runtime.spec.output.streaming_tail_lines
        return (
            "\n".join(self._tail.decode("utf-8", errors="ignore").splitlines()[-lines:])
            if lines
            else ""
        )

    @property
    def media_type(self) -> str:
        if self._store_redacted and self._saw_binary:
            return "text/plain; charset=utf-8"
        if self._saw_binary:
            return "application/octet-stream"
        return (
            "application/x-ndjson"
            if self._saw_structured
            else "text/plain; charset=utf-8"
        )

    def write(self, destination: Any, chunk: Any) -> None:
        if self.chunks >= self._runtime.spec.output.max_stream_chunks:
            raise ArtifactPolicyError("stream staging chunk budget exceeded")
        self.chunks += 1
        if isinstance(chunk, str):
            for i in range(0, len(chunk), _BLOCK):
                self._stage(destination, chunk[i : i + _BLOCK].encode())
        elif isinstance(chunk, (bytes, bytearray, memoryview)):
            self._saw_binary = True
            view = memoryview(chunk)
            if view.c_contiguous:
                view = view.cast("B")
            for i in range(0, len(view), _BLOCK):
                self._stage(destination, bytes(view[i : i + _BLOCK]))
        else:
            self._saw_structured = True
            raw = (
                json.dumps(
                    json_value(chunk), ensure_ascii=False, sort_keys=True
                ).encode()
                + b"\n"
            )
            safe = (
                json.dumps(
                    self._runtime.redact(chunk, self._context),
                    ensure_ascii=False,
                    sort_keys=True,
                ).encode()
                + b"\n"
            )
            self._stage(destination, raw, safe)
        self._check_time()

    def _check_time(self) -> None:
        if self._deadline is not None and time.monotonic() >= self._deadline:
            raise TimeoutError("stream collection deadline exceeded")

    def _stage(
        self, destination: Any, raw: bytes, visible: bytes | None = None
    ) -> None:
        self._check_time()
        visible = raw if visible is None else visible
        self._visible_bytes += len(visible)
        if (
            max(self._staged_bytes + len(raw), self._visible_bytes)
            > self._runtime.spec.output.max_stream_bytes
        ):
            raise ArtifactPolicyError("stream staging byte budget exceeded")
        if not self._multipart:
            self._store._reserve_usage(self._run_key, len(raw))
        self._staged_bytes += len(raw)
        self._raw_hash.update(raw)
        if not self._store_redacted:
            self._runtime.lens.accounting.grow(self._context, len(raw))
            destination.write(raw)
        if self._whole is not None:
            if self._visible_bytes > _WHOLE_TEXT_LIMIT:
                raise ArtifactPolicyError(
                    "whole-text redactor exceeds safe staging limit"
                )
            self._whole.extend(visible)
            return
        for i in range(0, len(visible), _BLOCK):
            self._feed(
                destination, self._decoder.decode(visible[i : i + _BLOCK]), False
            )

    def _feed(self, destination: Any, text: str, final: bool) -> None:
        for window in self._windows:
            text = window.feed(text, final)
            if len(text) > _WHOLE_TEXT_LIMIT:
                raise ArtifactPolicyError("regex expansion exceeds safe staging limit")
        self._emit(destination, text.encode())

    def _emit(self, destination: Any, payload: bytes) -> None:
        policy = self._runtime.spec.output
        if self._runtime.lens.output_inspector:
            payload = inspect_text(
                self._runtime.lens, payload.decode(), self._label
            ).encode()
        self._written += len(payload)
        if self._written > policy.max_stream_bytes:
            raise ArtifactPolicyError("redacted stream byte budget exceeded")
        self._visible_hash.update(payload)
        if self._store_redacted:
            self._runtime.lens.accounting.grow(self._context, len(payload))
            destination.write(payload)
        if policy.max_inline_bytes and policy.streaming_tail_lines:
            self._tail = (self._tail + payload)[-policy.max_inline_bytes :]

    def finalize(self, destination: Any) -> None:
        if self._whole is None:
            self._feed(destination, self._decoder.decode(b"", final=True), True)
        else:
            visible = self._runtime.redact(
                self._whole.decode(errors="replace"), self._context
            )
            if not isinstance(visible, str):
                visible = json.dumps(visible, ensure_ascii=False)
            self._emit(destination, visible.encode())
        self.redacted = self._raw_hash.digest() != self._visible_hash.digest()
        self._check_time()

    def persist(self, buffer):
        self.release()
        kwargs = dict(
            media_type=self.media_type,
            redacted=self.redacted,
            preview="Streaming output stored as an artifact.",
        )
        if self._multipart:
            return buffer.finish(**kwargs)
        buffer.seek(0)
        return self._store.put_stream(buffer, metadata=self._metadata, **kwargs)

    def release(self) -> None:
        if not self._multipart:
            self._store._release_usage(self._run_key, self._staged_bytes)
        self._staged_bytes = 0
        self._whole = None
