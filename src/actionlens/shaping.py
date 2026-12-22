from __future__ import annotations

import json
from hashlib import sha256
from typing import Any
from urllib.parse import urlsplit

from .artifacts import ArtifactPolicyError
from .models import (
    ArtifactPolicy,
    ArtifactRef,
    OutputPolicy,
    StructuredToolOutput,
    ToolCallContext,
)
from .quota import QuotaExceeded
from .security import inspect_text


class _StreamedArtifact:
    def __init__(self, *, artifact: ArtifactRef, tail: str, chunks: int) -> None:
        self.artifact = artifact
        self.tail = tail
        self.chunks = chunks


class _StreamedArtifactFailure:
    def __init__(self, error: ArtifactPolicyError) -> None:
        self.error = error


class OutputShaping:
    def _shape_output(
        self, context: ToolCallContext, result: Any
    ) -> tuple[StructuredToolOutput, ArtifactRef | None]:
        if isinstance(result, StructuredToolOutput):
            return self._shape_delegated_output(context, result)
        if isinstance(result, _StreamedArtifactFailure):
            return (
                StructuredToolOutput(
                    status="FAILED",
                    result_summary="Streaming result could not be persisted as an artifact.",
                    error_taxonomy="ArtifactPolicyDenied",
                    recovery_hint=(
                        "Configure a compatible artifact policy before running this "
                        "streaming tool again."
                    ),
                    governance={"reason": str(result.error)},
                ),
                None,
            )
        if isinstance(result, _StreamedArtifact):
            return (
                StructuredToolOutput(
                    status="SUCCESS",
                    result_summary=(
                        "Streaming result stored as an artifact; returning the configured "
                        "tail of model-visible lines."
                    ),
                    result=_truncate_utf8(
                        result.tail, self.spec.output.max_inline_bytes
                    )
                    or None,
                    artifact_refs=[result.artifact],
                    governance={
                        "streaming": True,
                        "chunks": result.chunks,
                        "tail_lines": self.spec.output.streaming_tail_lines,
                    },
                ),
                result.artifact,
            )
        if isinstance(result, ArtifactRef):
            try:
                self._validate_output_reference(result, context)
            except ArtifactPolicyError as exc:
                return (
                    StructuredToolOutput(
                        status="FAILED",
                        result_summary="Artifact reference does not comply with security policy.",
                        error_taxonomy="ArtifactPolicyDenied",
                        governance={"reason": str(exc)},
                    ),
                    None,
                )
            result = self._visible_reference(result, context)
            return (
                StructuredToolOutput(
                    status="SUCCESS",
                    result_summary="Tool returned an external artifact reference.",
                    artifact_refs=[result],
                    governance={"reference_only": True},
                ),
                result,
            )
        if self.lens.output_inspector:
            original = (
                result if isinstance(result, str) else _json_bytes(result).decode()
            )
            checked = inspect_text(self.lens, original, self._output_label(context))
            if checked != original:
                result = checked
        visible_result = self._redact_visible_result(result, context)
        raw_bytes = _json_bytes(visible_result)
        item_count = _top_level_item_count(visible_result)
        exceeds_bytes = len(raw_bytes) > self.spec.output.max_inline_bytes
        exceeds_items = (
            item_count is not None and item_count > self.spec.output.max_inline_items
        )
        if not exceeds_bytes and not exceeds_items:
            return (
                StructuredToolOutput(
                    status="SUCCESS",
                    result_summary=_summary(
                        visible_result,
                        output_policy=self.spec.output,
                        artifact_policy=self.lens.artifact_store.policy,
                    ),
                    result=visible_result,
                ),
                None,
            )
        policy = self.lens.artifact_store.policy
        value_to_store = (
            visible_result if policy.raw_mode == "redact_then_store" else result
        )
        model_preview = _preview_value(
            visible_result,
            limit=self.spec.output.max_inline_bytes,
            max_items=self.spec.output.max_inline_items,
        )
        try:
            from .artifacts.fs import _serialize_artifact

            self.lens.accounting.grow(
                context, len(_serialize_artifact(value_to_store, None)[0])
            )
            artifact = self.lens.artifact_store.put(
                value_to_store,
                metadata=self._artifact_metadata(context),
                preview=model_preview,
                redacted=_json_bytes(visible_result) != _json_bytes(result),
            )
        except (ArtifactPolicyError, QuotaExceeded) as exc:
            return (
                StructuredToolOutput(
                    status="FAILED",
                    result_summary="Result exceeds inline limit and artifact policy denies storage.",
                    error_taxonomy="ArtifactPolicyDenied",
                    recovery_hint="Reduce tool output or return a pre-persisted ArtifactRef from the business system.",
                    governance={"artifact_policy": policy.raw_mode, "reason": str(exc)},
                ),
                None,
            )
        inline_preview = _truncate_utf8(
            model_preview, self.spec.output.max_inline_bytes
        )
        limits = []
        if exceeds_bytes:
            limits.append(f"{self.spec.output.max_inline_bytes} UTF-8 bytes")
        if exceeds_items:
            limits.append(f"{self.spec.output.max_inline_items} top-level items")
        return (
            StructuredToolOutput(
                status="SUCCESS",
                result_summary=(
                    f"Result exceeds the inline limit ({', '.join(limits)}); "
                    "it has been truncated and stored as an artifact."
                ),
                result=inline_preview,
                artifact_refs=[artifact],
                governance={"truncated": True},
            ),
            artifact,
        )

    def _shape_delegated_output(
        self,
        context: ToolCallContext,
        delegated: StructuredToolOutput,
    ) -> tuple[StructuredToolOutput, ArtifactRef | None]:
        """Apply local output policy to a successful delegated tool response."""

        if delegated.status != "SUCCESS":
            return (
                StructuredToolOutput(
                    status="FAILED",
                    result_summary="A delegated tool returned a non-success result.",
                    error_taxonomy=delegated.error_taxonomy or "DelegatedToolFailure",
                    recovery_hint=(
                        "Inspect the delegated tool's durable status before retrying "
                        "a side-effecting operation."
                    ),
                    governance={"delegated_status": delegated.status},
                ),
                None,
            )

        shaped, local_ref = self._shape_output(context, delegated.result)
        if shaped.status != "SUCCESS":
            return shaped, local_ref
        # A remote runner's artifact preview is untrusted input. It may not
        # have been produced under this lens's redaction or confidentiality
        # policy, so never copy it into local model output or trajectories.
        try:
            for ref in delegated.artifact_refs:
                self._validate_output_reference(ref, context)
        except ArtifactPolicyError:
            return StructuredToolOutput(
                status="FAILED",
                result_summary="Delegated artifact reference violates local policy.",
                error_taxonomy="ArtifactPolicyDenied",
            ), None
        delegated_refs = [
            self._visible_reference(ref, context).model_copy(update={"preview": None})
            for ref in delegated.artifact_refs
        ]
        artifact_refs: list[ArtifactRef] = []
        seen_refs: set[tuple[str, str]] = set()
        for ref in [*delegated_refs, *shaped.artifact_refs]:
            identity = (ref.uri, ref.sha256)
            if identity not in seen_refs:
                seen_refs.add(identity)
                artifact_refs.append(ref)
        summary = shaped.result_summary
        if delegated_refs and delegated.result is None:
            summary = "Delegated tool returned artifact references."
        return (
            StructuredToolOutput(
                status="SUCCESS",
                result_summary=summary,
                result=shaped.result,
                artifact_refs=artifact_refs,
                governance={
                    **shaped.governance,
                    "delegated": True,
                    "delegated_artifact_previews_withheld": bool(delegated_refs),
                },
            ),
            local_ref or (delegated_refs[0] if delegated_refs else None),
        )

    def _visible_reference(
        self, ref: ArtifactRef, context: ToolCallContext
    ) -> ArtifactRef:
        # Preserve the store identity; only descriptive, model-visible fields
        # are transformed. The store rechecks authoritative ACL/crypto data.
        updates = {
            "preview": self.redact(ref.preview, context),
            "confidentiality": self.redact(ref.confidentiality, context),
        }
        if ref.provenance is not None:
            updates["provenance"] = type(ref.provenance).model_validate(
                self.redact(ref.provenance.model_dump(mode="json"), context)
            )
        updates["preview"] = (
            _truncate_utf8(str(updates["preview"]), self.spec.output.max_inline_bytes)
            if updates["preview"] is not None
            else None
        )
        return ref.model_copy(update=updates)

    def _validate_output_reference(
        self, artifact: ArtifactRef, context: ToolCallContext
    ) -> None:
        uri = artifact.uri
        scheme = urlsplit(uri).scheme
        if scheme == "artifact" and hasattr(self.lens.artifact_store, "catalog"):
            stored = self.lens._resolve_artifact(artifact, context)
            self.lens.artifact_store._authorize_read(
                stored, context.model_dump(mode="json")
            )
            self.lens._inherit(stored, context)
            return
        if scheme in {"", "file"} or (len(uri) >= 3 and uri[1] == ":"):
            if self.lens.artifact_store.policy.raw_mode == "reference_only":
                raise ArtifactPolicyError(
                    "reference_only mode requires an approved external URI scheme"
                )
            self.lens.artifact_store._local_path(artifact)
        else:
            self.lens.artifact_store.validate_reference(artifact)


def _summary(
    value: Any,
    *,
    output_policy: OutputPolicy,
    artifact_policy: ArtifactPolicy,
) -> str:
    content_allowed = (
        output_policy.summary_includes_content
        and artifact_policy.raw_mode not in {"deny", "reference_only"}
        and artifact_policy.encryption != "provider"
    )
    summary_limit = min(160, output_policy.max_inline_bytes)
    if isinstance(value, str):
        if content_allowed:
            return _truncate_utf8(value, summary_limit, marker="...(truncated)")
        return (
            "Returned string "
            f"({len(value.encode('utf-8'))} UTF-8 bytes, sha256={sha256(value.encode('utf-8')).hexdigest()[:12]})"
        )
    if isinstance(value, dict):
        if not content_allowed:
            return f"Returned dict with {len(value)} keys"
        if output_policy.summary_fields is not None:
            selected = {
                name: value[name]
                for name in output_policy.summary_fields
                if name in value
            }
            if not selected:
                return "Returned dict with no configured summary fields present"
            rendered = json.dumps(
                selected, ensure_ascii=False, default=str, separators=(",", ":")
            )
            return "Returned dict summary: " + _truncate_utf8(
                rendered, summary_limit, marker="...(truncated)"
            )
        return f"Returned dict with keys: {', '.join(list(map(str, value.keys()))[:8])}"
    if isinstance(value, (list, tuple, set, frozenset)):
        return f"Returned {type(value).__name__} with {len(value)} items"
    return f"Returned {type(value).__name__}"


def _preview_value(value: Any, *, limit: int, max_items: int) -> str:
    value = _truncate_top_level_items(value, max_items)
    if isinstance(value, str):
        text = value
    else:
        text = json.dumps(value, ensure_ascii=False, default=str, separators=(",", ":"))
    return _truncate_utf8(text, limit, marker="...(artifact preview truncated)")


def _truncate_utf8(text: str, limit: int, *, marker: str = "") -> str:
    if limit <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    marker_bytes = marker.encode("utf-8")
    prefix_limit = limit - len(marker_bytes)
    if prefix_limit < 0:
        marker = ""
        prefix_limit = limit
    prefix = encoded[:prefix_limit]
    while prefix:
        try:
            visible = prefix.decode("utf-8")
            return visible + marker
        except UnicodeDecodeError:
            prefix = prefix[:-1]
    return marker if len(marker.encode("utf-8")) <= limit else ""


def _top_level_item_count(value: Any) -> int | None:
    if isinstance(value, (dict, list, tuple, set, frozenset)):
        return len(value)
    return None


def _truncate_top_level_items(value: Any, max_items: int) -> Any:
    if max_items < 0:
        return value
    if isinstance(value, dict):
        return dict(list(value.items())[:max_items])
    if isinstance(value, list):
        return value[:max_items]
    if isinstance(value, tuple):
        return value[:max_items]
    if isinstance(value, (set, frozenset)):
        return sorted(value, key=lambda item: repr(item))[:max_items]
    return value


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, default=str, sort_keys=True).encode(
        "utf-8"
    )
