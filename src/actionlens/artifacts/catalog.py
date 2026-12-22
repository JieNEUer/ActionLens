"""PostgreSQL is the authority for object visibility, lineage and evidence."""

from __future__ import annotations

from datetime import timedelta
from typing import Protocol

from actionlens.models import ArtifactRef

from .base import ArtifactAccessDenied, ArtifactPolicyError

CATALOG_SQL = """
CREATE TABLE IF NOT EXISTS actionlens_artifacts(
  id text PRIMARY KEY, status text NOT NULL CHECK(status IN ('STAGING','COMMITTED','QUARANTINED','DELETING','DELETED')),
  descriptor jsonb, lease timestamptz, upload_id text, hashes jsonb,
  parent text REFERENCES actionlens_artifacts(id), expires timestamptz, reason text, evidence_ref text, scan_id text
);
CREATE INDEX IF NOT EXISTS idx_al_stage ON actionlens_artifacts(lease) WHERE status IN ('STAGING','DELETING');
CREATE INDEX IF NOT EXISTS idx_al_parent ON actionlens_artifacts(parent) WHERE status<>'DELETED';
CREATE INDEX IF NOT EXISTS idx_al_art_expiry ON actionlens_artifacts(expires) WHERE status='COMMITTED';
"""


class ArtifactCatalog(Protocol):
    def begin_staging(self, artifact_id: str, *, lease_sec: float) -> None: ...
    def renew(self, artifact_id: str, upload_id: str, lease_sec: float) -> None: ...
    def commit_staging(self, descriptor: ArtifactRef, hashes: list[str]) -> None: ...
    def resolve_handle(self, artifact_id: str, *, scope: dict) -> ArtifactRef: ...
    def mark_quarantined(
        self, artifact_id: str, *, reason: str, evidence_ref: str
    ) -> None: ...
    def lookup(self, artifact_id: str) -> tuple[ArtifactRef, list[str]]: ...
    def claim_cleanup(self, limit: int) -> list[dict]: ...
    def deleted(self, artifact_id: str) -> None: ...
    def record_scan(self, artifact_id: str, scan_id: str) -> None: ...


class PostgresArtifactCatalog:
    def __init__(self, repository):
        self.db = repository

    def begin_staging(self, artifact_id, *, lease_sec):
        with self.db._connection() as c, c.transaction():
            c.execute(
                """INSERT INTO actionlens_artifacts(id,status,lease)
              VALUES(%s,'STAGING',clock_timestamp()+%s)""",
                (artifact_id, timedelta(seconds=lease_sec)),
            )

    def renew(self, artifact_id, upload_id, lease_sec):
        with self.db._connection() as c, c.transaction():
            if not c.execute(
                """UPDATE actionlens_artifacts SET upload_id=%s,lease=clock_timestamp()+%s
                WHERE id=%s AND status='STAGING' AND lease>clock_timestamp()""",
                (upload_id, timedelta(seconds=lease_sec), artifact_id),
            ).rowcount:
                raise ArtifactPolicyError("staging lease expired")

    def commit_staging(self, descriptor, hashes, *, quota=None):
        with self.db._connection() as c, c.transaction():
            parent = None
            if descriptor.provenance:
                source = descriptor.provenance.source_ref
                if source.uri.startswith("artifact://"):
                    parent = source.uri.removeprefix("artifact://")
                    row = c.execute(
                        """SELECT descriptor FROM actionlens_artifacts
                        WHERE id=%s AND status='COMMITTED' FOR SHARE""",
                        (parent,),
                    ).fetchone()
                    if (
                        not row
                        or row["descriptor"]["sha256"] != source.sha256
                        or row["descriptor"]["access_scope"] != descriptor.access_scope
                    ):
                        raise ArtifactPolicyError("invalid lineage source")
                    from actionlens.models import DataFlowLabel, RunFlowState

                    joined = RunFlowState.model_validate(
                        descriptor.label.model_dump()
                    ).join(DataFlowLabel.model_validate(row["descriptor"]["label"]))
                    descriptor.label = DataFlowLabel.model_validate(joined.model_dump())
            if not c.execute(
                """UPDATE actionlens_artifacts SET status='COMMITTED', lease=NULL, upload_id=NULL,
                  descriptor=%s, hashes=%s, parent=%s, expires=%s WHERE id=%s AND status='STAGING' AND lease>clock_timestamp()""",
                (
                    self.db._json_adapter(descriptor.model_dump(mode="json")),
                    self.db._json_adapter(hashes),
                    parent,
                    descriptor.expires_at,
                    descriptor.artifact_id,
                ),
            ).rowcount:
                raise ArtifactPolicyError("staging lease expired")

            if quota is not None:
                edit = self.db._edit(quota.scope, quota.budget_id, connection=c)
                self.db._settle(edit, quota, descriptor.size_bytes, None)

    def lookup(self, artifact_id):
        with self.db._connection() as c:
            row = c.execute(
                """SELECT descriptor,hashes FROM actionlens_artifacts
                WHERE id=%s AND status='COMMITTED' AND (expires IS NULL OR expires>clock_timestamp())""",
                (artifact_id,),
            ).fetchone()
        if not row:
            raise ArtifactAccessDenied("artifact unavailable")
        return ArtifactRef.model_validate(row["descriptor"]), row["hashes"]

    def resolve_handle(self, artifact_id, *, scope):
        ref, _ = self.lookup(artifact_id)
        if any(scope.get(k) != v for k, v in ref.access_scope.items()):
            raise ArtifactAccessDenied("artifact scope mismatch")
        return ref

    def mark_quarantined(self, artifact_id, *, reason, evidence_ref):
        with self.db._connection() as c, c.transaction():
            if not c.execute(
                """UPDATE actionlens_artifacts SET status='QUARANTINED',reason=%s,evidence_ref=%s
                WHERE id=%s AND status='COMMITTED'""",
                (reason, evidence_ref, artifact_id),
            ).rowcount:
                raise ArtifactAccessDenied("artifact unavailable")

    def record_scan(self, artifact_id, scan_id):
        with self.db._connection() as c, c.transaction():
            c.execute(
                "UPDATE actionlens_artifacts SET scan_id=%s WHERE id=%s",
                (scan_id, artifact_id),
            )

    def claim_cleanup(self, limit):
        if limit <= 0:
            raise ValueError("invalid cleanup limit")
        with self.db._connection() as c, c.transaction():
            rows = c.execute(
                """SELECT id,upload_id FROM actionlens_artifacts a
             WHERE (status IN ('STAGING','DELETING') AND lease<=now())
                OR (status='COMMITTED' AND expires<=now() AND NOT EXISTS(
                    SELECT 1 FROM actionlens_artifacts b WHERE b.parent=a.id AND b.status<>'DELETED'))
             ORDER BY lease NULLS LAST LIMIT %s FOR UPDATE SKIP LOCKED""",
                (limit,),
            ).fetchall()
            # Recheck children after acquiring the parent lock, in a fresh snapshot.
            return c.execute(
                """UPDATE actionlens_artifacts a SET status='DELETING', lease=now()+interval '5 minutes'
                 WHERE id=ANY(%s) AND NOT EXISTS(SELECT 1 FROM actionlens_artifacts b WHERE b.parent=a.id AND b.status<>'DELETED')
                 RETURNING id,upload_id""",
                ([row["id"] for row in rows],),
            ).fetchall()

    def deleted(self, artifact_id):
        with self.db._connection() as c, c.transaction():
            c.execute(
                """UPDATE actionlens_artifacts SET status='DELETED',lease=NULL,upload_id=NULL,hashes=NULL,descriptor=NULL
                WHERE id=%s AND status IN ('STAGING','DELETING')""",
                (artifact_id,),
            )
