"""Bounded multipart writers and verified range reads over immutable object keys."""

from __future__ import annotations

import io
import re
from contextlib import contextmanager, suppress
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from typing import Protocol
from uuid import uuid4

from actionlens.models import ArtifactPolicy, ArtifactRef, DataFlowLabel

from .base import ArtifactPolicyError
from .catalog import ArtifactCatalog, PostgresArtifactCatalog
from .fs import FileArtifactStore, _serialize_artifact

_BLOCK = 65536
_PART = 5 * 1024 * 1024


class ArtifactBlobBackend(Protocol):
    encryption: dict

    def open_multipart_upload(self, key: str) -> str: ...
    def upload_part(
        self, key: str, upload_id: str, part_no: int, data: bytes
    ) -> str: ...
    def complete_upload(self, key: str, upload_id: str, parts: list[str]) -> None: ...
    def abort_upload(self, key: str, upload_id: str) -> None: ...
    def read_range(self, key: str, offset: int, length: int) -> bytes: ...
    def delete_object(self, key: str) -> None: ...


class S3BlobBackend:
    """Accepts an injected boto3-compatible S3 client. No cloud SDK at import time."""

    def __init__(self, client, bucket, *, prefix="actionlens/", kms_key_id=None):
        self.client, self.bucket, self.prefix = client, bucket, prefix
        self.encryption = (
            {"ServerSideEncryption": "AES256"}
            if not kms_key_id
            else {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": kms_key_id}
        )

    def _object(self, key):
        return {"Bucket": self.bucket, "Key": self.prefix + key}

    def open_multipart_upload(self, key):
        return self.client.create_multipart_upload(
            **self._object(key), **self.encryption
        )["UploadId"]

    def upload_part(self, key, upload_id, part_no, data):
        return self.client.upload_part(
            **self._object(key), UploadId=upload_id, PartNumber=part_no, Body=data
        )["ETag"]

    def complete_upload(self, key, upload_id, parts):
        self.client.complete_multipart_upload(
            **self._object(key),
            UploadId=upload_id,
            MultipartUpload={
                "Parts": [
                    {"PartNumber": i, "ETag": etag} for i, etag in enumerate(parts, 1)
                ]
            },
        )

    def abort_upload(self, key, upload_id):
        try:
            self.client.abort_multipart_upload(**self._object(key), UploadId=upload_id)
        except Exception as exc:
            if (
                getattr(exc, "response", {}).get("Error", {}).get("Code")
                != "NoSuchUpload"
            ):
                raise

    def read_range(self, key, offset, length):
        body = self.client.get_object(
            **self._object(key), Range=f"bytes={offset}-{offset + length - 1}"
        )["Body"]
        try:
            return body.read(length + 1)
        finally:
            body.close()

    def delete_object(self, key):
        self.client.delete_object(**self._object(key))


class LocalBlobBackend:
    """Development backend. Root must be private to the host process."""

    encryption = {}

    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key):
        if not re.fullmatch("art_[0-9a-f]{24}", key):
            raise ValueError("invalid object key")
        return self.root / key

    def open_multipart_upload(self, key):
        self._path(key).with_suffix(".part").touch(exist_ok=False)
        return key

    def upload_part(self, key, upload_id, part_no, data):
        with self._path(key).with_suffix(".part").open("ab") as f:
            f.write(data)
        return sha256(data).hexdigest()

    def complete_upload(self, key, upload_id, parts):
        self._path(key).with_suffix(".part").replace(self._path(key))

    def abort_upload(self, key, upload_id):
        self._path(key).with_suffix(".part").unlink(missing_ok=True)

    def read_range(self, key, offset, length):
        with self._path(key).open("rb") as f:
            f.seek(offset)
            return f.read(length)

    def delete_object(self, key):
        self._path(key).unlink(missing_ok=True)


class _Writer:
    def __init__(self, store, metadata):
        self.store = store
        self.metadata = metadata or {}
        self.key = "art_" + uuid4().hex[:24]
        self.buffer = bytearray()
        self.digest = sha256()
        self.parts = []
        self.hashes = []
        self.size = 0
        self.upload = None
        self.committing = False
        self.quota = None

    def start(self):
        s = self.store
        if s.policy.max_bytes_per_run is not None:
            m = self.metadata
            self.quota = s.quota_store.reserve(
                (m["project"], m["environment"], m.get("tenant_id"), m["run_id"]),
                budget_id="artifact:" + s.policy.policy_id,
                max_bytes=s.policy.max_bytes_per_run,
                reservation_lease_sec=s.lease_sec,
                idle_ttl_sec=s.policy.budget_idle_ttl_sec or 86400,
            )
        s.catalog.begin_staging(self.key, lease_sec=s.lease_sec)
        self.upload = s.backend.open_multipart_upload(self.key)
        s.catalog.renew(self.key, self.upload, s.lease_sec)

    def write(self, payload):
        view = memoryview(payload)
        while view:
            n = min(_PART - len(self.buffer), len(view))
            self.buffer.extend(view[:n])
            view = view[n:]
            if len(self.buffer) == _PART:
                self._flush()
        return len(payload)

    def _flush(self):
        s = self.store
        s.catalog.renew(self.key, self.upload, s.lease_sec)
        if self.quota:
            s.quota_store.extend(self.quota, bytes_delta=len(self.buffer))
        self.digest.update(self.buffer)
        self.size += len(self.buffer)
        self.hashes.extend(
            sha256(memoryview(self.buffer)[i : i + _BLOCK]).hexdigest()
            for i in range(0, len(self.buffer), _BLOCK)
        )
        self.parts.append(
            s.backend.upload_part(
                self.key, self.upload, len(self.parts) + 1, bytes(self.buffer)
            )
        )
        self.buffer.clear()

    def finish(
        self, *, media_type, redacted, preview, provenance=None, media_metadata=None
    ):
        s = self.store
        s._validate_write_policy(media_type)
        if self.buffer or not self.parts:
            self._flush()
        ttl = s.policy.retention_days
        ref = ArtifactRef(
            artifact_id=self.key,
            descriptor_id=self.key,
            uri="artifact://" + self.key,
            media_type=media_type,
            size_bytes=self.size,
            sha256=self.digest.hexdigest(),
            redacted=redacted,
            preview=None if s.backend.encryption else preview,
            expires_at=None
            if ttl is None
            else datetime.now(timezone.utc) + timedelta(days=ttl),
            access_scope={
                k: self.metadata.get(k)
                for k in ("project", "environment", "tenant_id", "actor_id")
            },
            label=DataFlowLabel.model_validate(self.metadata.get("label", {})),
            source_tool=self.metadata.get("tool_name"),
            confidentiality={
                "encrypted": bool(s.backend.encryption),
                "encryption": s.backend.encryption,
                "raw_mode": "redact_then_store"
                if self.metadata.get("stored_redacted")
                else s.policy.raw_mode,
                "plaintext_size_bytes": self.size,
            },
            provenance=provenance,
            media_metadata=media_metadata,
        )
        s.backend.complete_upload(self.key, self.upload, self.parts)
        self.committing = True
        if (
            self.quota
            and isinstance(s.catalog, PostgresArtifactCatalog)
            and s.catalog.db is s.quota_store
        ):
            # Object visibility and the byte charge share one database commit.
            s.catalog.commit_staging(ref, self.hashes, quota=self.quota)
        else:
            s.catalog.commit_staging(ref, self.hashes)
            if self.quota:
                s.quota_store.commit(self.quota, actual_bytes=self.size)
        return ref

    def abort(self):
        s = self.store
        if self.quota:
            s.quota_store.release(self.quota, reason="upload failed")
        # A lost COMMIT response must never delete a committed object.
        if self.upload and not self.committing:
            s.backend.abort_upload(self.key, self.upload)
            s.backend.delete_object(self.key)
            s.catalog.deleted(self.key)


class ObjectArtifactStore:
    distributed = True
    _validate_write_policy = FileArtifactStore._validate_write_policy
    validate_reference = FileArtifactStore.validate_reference
    _authorize_read = FileArtifactStore._authorize_read

    def __init__(
        self,
        catalog: ArtifactCatalog,
        backend: ArtifactBlobBackend,
        *,
        authorizer,
        policy=None,
        lease_sec=120,
        quota_store=None,
    ):
        self.catalog, self.backend, self.authorizer = catalog, backend, authorizer
        self.policy = policy or ArtifactPolicy()
        self.lease_sec = lease_sec
        self.quota_store = quota_store or getattr(catalog, "db", None)
        if (
            lease_sec <= 0
            or self.policy.max_bytes_per_run is not None
            and not self.quota_store
        ):
            raise ValueError("invalid staging lease or missing quota store")
        if self.policy.encryption == "provider" and not backend.encryption:
            raise ArtifactPolicyError("encryption required")

    @contextmanager
    def multipart(self, metadata):
        if self.policy.raw_mode in {"reference_only", "deny"}:
            raise ArtifactPolicyError("artifact storage denied")
        writer = _Writer(self, metadata)
        try:
            writer.start()
            yield writer
        finally:
            if not writer.committing:
                with suppress(Exception):
                    writer.abort()

    def put(self, value, *, media_type=None, **kwargs):
        data, media, _ = _serialize_artifact(value, media_type)
        return self.put_stream(io.BytesIO(data), media_type=media, **kwargs)

    def put_stream(
        self,
        source,
        *,
        metadata=None,
        media_type="application/octet-stream",
        redacted=False,
        preview=None,
        **kwargs,
    ):
        self._validate_write_policy(media_type)
        with self.multipart(metadata) as writer:
            while data := source.read(_BLOCK):
                writer.write(data)
            return writer.finish(
                media_type=media_type, preview=preview, redacted=redacted, **kwargs
            )

    def resolve(self, artifact, *, context):
        key = artifact if isinstance(artifact, str) else artifact.artifact_id
        ref = self.catalog.resolve_handle(key, scope=context)
        if not isinstance(artifact, str) and (
            artifact.uri != ref.uri or artifact.sha256 != ref.sha256
        ):
            raise ArtifactPolicyError("descriptor mismatch")
        return ref

    def iter_bytes(self, artifact, *, context, offset=0, limit=None):
        if offset < 0 or limit is not None and limit < 0:
            raise ValueError("invalid range")
        ref = self.resolve(artifact, context=context)
        self._authorize_read(ref, context)
        _, hashes = self.catalog.lookup(ref.artifact_id)
        end = (
            min(ref.size_bytes, offset + limit) if limit is not None else ref.size_bytes
        )
        for pos in range(offset // _BLOCK * _BLOCK, end, _BLOCK):
            size = min(ref.size_bytes - pos, _BLOCK)
            data = self.backend.read_range(ref.artifact_id, pos, size)
            if len(data) != size or sha256(data).hexdigest() != hashes[pos // _BLOCK]:
                raise ArtifactPolicyError("object block checksum mismatch")
            yield data[max(0, offset - pos) : end - pos]

    def read_range(self, artifact, *, offset=0, limit=4096, context=None):
        return b"".join(
            self.iter_bytes(artifact, context=context or {}, offset=offset, limit=limit)
        )

    def read(self, artifact, *, context=None):
        return b"".join(self.iter_bytes(artifact, context=context or {}))

    def read_stream(self, artifact, destination, *, context=None):
        count = 0
        for block in self.iter_bytes(artifact, context=context or {}):
            if destination.write(block) != len(block):
                raise OSError("short artifact write")
            count += len(block)
        return count

    def inspect(self, artifact):
        ref, _ = self.catalog.lookup(artifact.artifact_id)
        return {
            "status": "ok" if ref.sha256 == artifact.sha256 else "mismatch",
            "size_bytes": ref.size_bytes,
        }

    def gc(self, *, limit=100):
        rows = self.catalog.claim_cleanup(limit)
        for row in rows:
            if row["upload_id"]:
                self.backend.abort_upload(row["id"], row["upload_id"])
            self.backend.delete_object(row["id"])
            self.catalog.deleted(row["id"])
        return len(rows)

    def reset_run(self, run_id, *, metadata=None):
        if self.policy.max_bytes_per_run is not None:
            from types import SimpleNamespace

            m = metadata or {}
            self.quota_store.reset_budget(
                project=m.get("project", "default"),
                run_id=run_id,
                budget_id="artifact:" + self.policy.policy_id,
                context=SimpleNamespace(**m) if "environment" in m else None,
            )
