from __future__ import annotations

import math
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from actionlens.identity import IDENTITY_VERSION, call_identity, identity_fields
from actionlens.models import TrajectoryEvent


@dataclass(frozen=True)
class OpenTelemetryMappingProfile:
    """Pinned mapping contract for a specific GenAI semantic-conventions snapshot."""

    profile_id: str
    semconv_revision: str
    operation_name_attribute: str = "gen_ai.operation.name"
    tool_name_attribute: str = "gen_ai.tool.name"
    tool_call_id_attribute: str = "gen_ai.tool_call.id"


OTEL_GENAI_PROFILE_V1 = OpenTelemetryMappingProfile(
    profile_id="actionlens.otel-genai.v1",
    semconv_revision="opentelemetry/semantic-conventions-genai@2026-07-21-development",
)


_TERMINAL_EVENTS = {
    "approval.denied",
    "approval.expired",
    "approval.pending",
    "tool_call.completed",
    "tool_call.failed",
    "tool_call.preflight_resolved",
}


class OpenTelemetrySink:
    """Safe GenAI span mapping; trajectories remain the unsampled source of truth."""

    def __init__(
        self,
        tracer: Any | None = None,
        *,
        strict: bool = False,
        span_timeout_sec: float = 900,
        max_active_spans: int = 10_000,
        provider: Any | None = None,
        profile: OpenTelemetryMappingProfile = OTEL_GENAI_PROFILE_V1,
    ):
        if (
            not math.isfinite(span_timeout_sec)
            or span_timeout_sec <= 0
            or max_active_spans <= 0
        ):
            raise ValueError("span timeout and capacity must be positive")
        self._timeout = span_timeout_sec
        self._capacity = max_active_spans
        self._started: OrderedDict[tuple[Any, ...], float] = OrderedDict()
        if tracer is None:
            try:
                from opentelemetry import trace
            except ImportError as exc:
                raise ImportError("Install ActionLens with the 'otel' extra") from exc
            if provider is None:
                provider = trace.get_tracer_provider()
            tracer = provider.get_tracer("actionlens")
        self._provider = provider
        self.tracer = tracer
        self.strict = strict
        self.profile = profile
        self._spans: dict[tuple[Any, ...], Any] = {}
        self._spans_lock = threading.Lock()
        self._closed = False
        self._error_count = 0
        self._error_lock = threading.Lock()

    @property
    def error_count(self) -> int:
        """Return the number of isolated sink failures observed so far."""

        with self._error_lock:
            return self._error_count

    def emit(self, event: TrajectoryEvent) -> None:
        try:
            self._emit(event)
        except Exception:
            with self._error_lock:
                self._error_count += 1
            if self.strict:
                raise

    def _emit(self, event: TrajectoryEvent) -> None:
        if not event.call_id:
            return
        self._expire()
        fields = event.model_dump()
        identity = call_identity(fields)
        if event.event_type == "tool_call.started":
            tool_name = event.tool_name or "unknown"
            parent = None
            if event.parent_call_id:
                parent_id = call_identity({**fields, "call_id": event.parent_call_id})
                with self._spans_lock:
                    parent = self._spans.get(parent_id)
            with _use_span(parent):
                span = self.tracer.start_span(f"execute_tool {tool_name}")
            try:
                for key, value in {
                    self.profile.operation_name_attribute: "execute_tool",
                    self.profile.tool_name_attribute: tool_name,
                    self.profile.tool_call_id_attribute: event.call_id,
                    "actionlens.project": event.project,
                    "actionlens.session_id": event.session_id,
                    "actionlens.run_id": event.run_id,
                    "actionlens.call_id": event.call_id,
                    **{
                        f"actionlens.{key}": value
                        for key, value in identity_fields(fields).items()
                        if value is not None
                    },
                    **{
                        f"actionlens.{key}": value
                        for key, value in {
                            "actor_id": event.actor_id,
                            "framework": event.framework,
                            "attempt": event.attempt,
                        }.items()
                        if value is not None
                    },
                    "actionlens.otel.mapping_profile": self.profile.profile_id,
                    "actionlens.otel.semconv_revision": self.profile.semconv_revision,
                }.items():
                    span.set_attribute(key, value)
            except Exception:
                span.end()
                raise
            finished = []
            with self._spans_lock:
                if self._closed:
                    close_new_span = True
                else:
                    close_new_span = False
                    previous = self._spans.pop(identity, None)
                    if previous is not None:
                        finished.append(previous)
                    self._started.pop(identity, None)
                    if len(self._spans) >= self._capacity:
                        oldest, _ = self._started.popitem(last=False)
                        finished.append(self._spans.pop(oldest))
                    self._spans[identity] = span
                    self._started[identity] = time.monotonic()
            for old in finished:
                old.end()
            if close_new_span:
                span.end()
            return
        terminal = event.event_type in _TERMINAL_EVENTS
        span = None
        try:
            with self._spans_lock:
                if terminal:
                    span = self._spans.pop(identity, None)
                    self._started.pop(identity, None)
                else:
                    span = self._spans.get(identity)
                if span is None:
                    return
                span.add_event(
                    event.event_type,
                    attributes={
                        "actionlens.event_id": event.event_id,
                        "actionlens.event.phase": event.phase,
                    },
                )
                if event.error is not None:
                    try:
                        from opentelemetry.trace import Status, StatusCode
                    except ImportError:
                        pass
                    else:
                        span.set_status(Status(StatusCode.ERROR, event.error.taxonomy))
                if terminal:
                    span.set_attribute(
                        "actionlens.tool.terminal_event", event.event_type
                    )
        finally:
            if terminal and span is not None:
                span.end()

    def activate_call(self, context: Any):
        # Async preflight runs on a worker. Attach in the business task and
        # detach there too, regardless of which thread consumes the outbox.
        identity = call_identity(
            {
                **context.model_dump(exclude={"metadata"}),
                "identity_version": IDENTITY_VERSION,
            }
        )
        with self._spans_lock:
            return _use_span(self._spans.get(identity))

    def _expire(self) -> None:
        expired = []
        with self._spans_lock:
            cutoff = time.monotonic() - self._timeout
            while self._started:
                key = next(iter(self._started))
                if self._started[key] > cutoff:
                    break
                self._started.pop(key)
                expired.append(self._spans.pop(key))
        for span in expired:
            span.end()

    def flush(self) -> None:
        self._expire()
        flush = getattr(self._provider, "force_flush", None)
        if flush is not None and flush() is False:
            raise TimeoutError("OpenTelemetry provider flush timed out")

    def close(self) -> None:
        with self._spans_lock:
            self._closed = True
            spans = list(self._spans.values())
            self._spans.clear()
            self._started.clear()
        for span in spans:
            span.end()

        self.flush()


@contextmanager
def _use_span(span):
    if span is None or not hasattr(span, "get_span_context"):
        yield
        return
    from opentelemetry import trace

    # The tool boundary already maps errors to sanitized events.
    with trace.use_span(
        span, end_on_exit=False, record_exception=False, set_status_on_exception=False
    ):
        yield
