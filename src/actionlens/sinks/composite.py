from __future__ import annotations

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import Any

from actionlens.models import TrajectoryEvent


@dataclass(frozen=True)
class SinkBinding:
    sink: Any
    strict: bool = False
    required: bool = True


class CompositeSink:
    def __init__(self, *sinks: Any | SinkBinding):
        self.bindings = [item if isinstance(item, SinkBinding) else SinkBinding(item) for item in sinks]
        self.error_count = 0

    def emit(self, event: TrajectoryEvent) -> None:
        for binding in self.bindings:
            try:
                binding.sink.emit(event)
            except Exception:
                self.error_count += 1
                if binding.strict:
                    raise

    @contextmanager
    def activate_call(self, context):
        with ExitStack() as stack:
            for binding in self.bindings:
                activate = getattr(binding.sink, "activate_call", None)
                if activate is not None:
                    stack.enter_context(activate(context))
            yield

    def flush(self) -> None:
        self._lifecycle("flush")

    def deliver(self, event: TrajectoryEvent) -> None:
        for binding in self.bindings:
            try:
                deliver = getattr(binding.sink, "deliver", None)
                if callable(deliver):
                    deliver(event)
                else:
                    if getattr(binding.sink, "queue_maxsize", None) is not None:
                        raise RuntimeError("queued child requires synchronous delivery")
                    names = ("write_error_count", "error_count", "dropped_count")
                    before = sum(int(getattr(binding.sink, name, 0)) for name in names)
                    binding.sink.emit(event)
                    if sum(int(getattr(binding.sink, name, 0)) for name in names) > before:
                        raise RuntimeError("child sink reported delivery failure")
            except Exception:
                self.error_count += 1
                if binding.required:
                    raise

    def close(self) -> None:
        self._lifecycle("close")

    def _lifecycle(self, method: str) -> None:
        for binding in self.bindings:
            try:
                getattr(binding.sink, method)()
            except Exception:
                self.error_count += 1
                if binding.strict:
                    raise
