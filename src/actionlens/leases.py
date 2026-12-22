"""One lazy renewal worker per runtime, with per-attempt ownership checks."""

from __future__ import annotations

import threading
import time
from typing import Any, NamedTuple


class Lease(NamedTuple):
    key: str
    owner_id: str
    fencing_token: int
    lease_seconds: float


class LeaseHandle:
    def __init__(self, coordinator: LeaseCoordinator, lease: Lease):
        self.coordinator = coordinator
        self.lease = lease
        self.interval = max(0.001, min(5.0, lease.lease_seconds / 3))
        self.due = time.monotonic() + self.interval
        self.failure: Exception | None = None
        self.renewing = False

    @property
    def failed(self) -> bool:
        return self.failure is not None

    def stop(self) -> None:
        self.coordinator.unregister(self)


class LeaseCoordinator:
    def __init__(self, repository: Any):
        self.repository = repository
        self._condition = threading.Condition()
        self._active: set[LeaseHandle] = set()
        self._worker: threading.Thread | None = None
        self._closed = False

    def register(self, lease: Lease) -> LeaseHandle:
        handle = LeaseHandle(self, lease)
        with self._condition:
            if self._closed:
                raise RuntimeError("lease coordinator closed")
            if self._worker is None:
                worker = threading.Thread(
                    target=self._run, name="actionlens-lease-heartbeat", daemon=True
                )
                worker.start()
                self._worker = worker
            self._active.add(handle)
            self._condition.notify_all()
        return handle

    def unregister(self, handle: LeaseHandle) -> None:
        with self._condition:
            self._active.discard(handle)
            # A terminal commit must see the result of an in-flight heartbeat.
            self._condition.wait_for(lambda: not handle.renewing)

    def close(self) -> None:
        with self._condition:
            self._closed = True
            for handle in self._active:
                handle.failure = RuntimeError("lease coordinator closed")
            self._active.clear()
            self._condition.notify_all()
            worker = self._worker
        if worker is not None and worker is not threading.current_thread():
            worker.join()

    def _run(self) -> None:
        while True:
            with self._condition:
                if not self._active:
                    # Avoid retaining unused runtimes or creating a thread for
                    # every call in a burst of fast sequential operations.
                    self._condition.wait_for(lambda: self._active or self._closed, 5)
                    if not self._active:
                        self._worker = None
                        return
                now = time.monotonic()
                delay = min(item.due for item in self._active) - now
                if delay > 0:
                    self._condition.wait(delay)
                    continue
                batch = [
                    h for h in self._active if h.due <= now + min(0.1, h.interval / 4)
                ]
                for handle in batch:
                    handle.renewing = True

            # Never hold the scheduler lock while borrowing a DB connection.
            try:
                failures = self._renew([h.lease for h in batch])
            except Exception as exc:
                failures = dict.fromkeys((h.lease for h in batch), exc)
            with self._condition:
                for handle in batch:
                    handle.renewing = False
                    if handle.lease in failures:
                        handle.failure = failures[handle.lease]
                        self._active.discard(handle)
                    else:
                        handle.due = now + handle.interval
                self._condition.notify_all()

    def _renew(self, leases: list[Lease]) -> dict[Lease, Exception]:
        renew_many = getattr(self.repository, "heartbeat_many", None)
        if callable(renew_many):
            renewed = renew_many(leases)
            return {
                lease: RuntimeError("lease heartbeat lost ownership")
                for lease in leases
                if lease not in renewed
            }

        failures = {}
        for lease in leases:
            try:
                if not self.repository.heartbeat(
                    lease.key,
                    owner_id=lease.owner_id,
                    fencing_token=lease.fencing_token,
                    lease_seconds=lease.lease_seconds,
                ):
                    failures[lease] = RuntimeError("lease heartbeat lost ownership")
            except Exception as exc:
                failures[lease] = exc
        return failures
