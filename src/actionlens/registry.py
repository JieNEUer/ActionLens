"""Independent host-approved pins. A changed definition invalidates old wrappers too."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass
from enum import Enum
from hashlib import sha256

from .models import RiskLevel


class PinStatus(str, Enum):
    PINNED_MATCH = "pinned_match"
    NEW_UNAPPROVED = "new_unapproved"
    DRIFT_DETECTED = "drift_detected"
    REVOKED = "revoked"


@dataclass(frozen=True)
class PinVerification:
    status: PinStatus
    definition_hash: str
    approved_risk: RiskLevel | None = None
    changed_fields: tuple[str, ...] = ()


def fingerprint(definition):
    return sha256(
        json.dumps(
            definition,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
    ).hexdigest()


class ToolDefinitionRegistry:
    """SQLite reference implementation. Share a durable file between local processes."""

    def __init__(self, path=":memory:"):
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("""CREATE TABLE IF NOT EXISTS pins(server text,tool text,candidate text,approved text,
            risk text,revoked integer,actor text,reason text,PRIMARY KEY(server,tool))""")

    def close(self):
        self.db.close()

    def _row(self, server, name):
        return self.db.execute(
            "SELECT candidate,approved,risk,revoked FROM pins WHERE server=? AND tool=?",
            (server, name),
        ).fetchone()

    def verify(self, server_id, tool_name, definition):
        digest = fingerprint(definition)
        with self.lock, self.db:
            self.db.execute(
                """INSERT INTO pins(server,tool,candidate,revoked) VALUES(?,?,?,0)
                ON CONFLICT(server,tool) DO UPDATE SET candidate=excluded.candidate""",
                (server_id, tool_name, json.dumps(definition)),
            )
            _, approved, risk, revoked = self._row(server_id, tool_name)
            if revoked:
                return PinVerification(PinStatus.REVOKED, digest)
            if not approved:
                return PinVerification(PinStatus.NEW_UNAPPROVED, digest)
            previous = json.loads(approved)
            if fingerprint(previous) != digest:
                diff = tuple(
                    sorted(
                        k
                        for k in previous.keys() | definition.keys()
                        if previous.get(k) != definition.get(k)
                    )
                )
                return PinVerification(
                    PinStatus.DRIFT_DETECTED, digest, changed_fields=diff
                )
            return PinVerification(PinStatus.PINNED_MATCH, digest, RiskLevel(risk))

    def matches(self, server, name, digest, risk):
        with self.lock:
            row = self._row(server, name)
            return bool(
                row
                and row[1]
                and not row[3]
                and row[2] == risk
                and fingerprint(json.loads(row[0]))
                == digest
                == fingerprint(json.loads(row[1]))
            )

    def approve(
        self, server_id, tool_name, definition_hash, *, approver, approved_risk
    ):
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self._row(server_id, tool_name)
            if (
                not approver.strip()
                or not row
                or fingerprint(json.loads(row[0])) != definition_hash
            ):
                raise ValueError("invalid approver or stale definition")
            self.db.execute(
                "UPDATE pins SET approved=candidate,risk=?,revoked=0,actor=?,reason=NULL WHERE server=? AND tool=?",
                (RiskLevel(approved_risk).value, approver, server_id, tool_name),
            )

    def revoke(self, server_id, tool_name, *, reason, actor):
        if not actor.strip() or not reason.strip():
            raise ValueError("actor and reason required")
        with self.lock, self.db:
            self.db.execute(
                "UPDATE pins SET revoked=1,actor=?,reason=? WHERE server=? AND tool=?",
                (actor, reason, server_id, tool_name),
            )
