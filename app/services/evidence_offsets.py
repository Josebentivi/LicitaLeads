"""Resolve document-relative citations using only their original chunk and text."""

from collections import Counter
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.models import Document, DocumentChunk, Evidence, FieldChange
from app.services.backups import BackupReceipt
from app.services.maintenance import fence_maintenance, run_blocking_maintenance


def evidence_fingerprint(
    procurement_id: UUID,
    document_id: UUID,
    page: int | None,
    locator: str | None,
    start: int | None,
    end: int | None,
    text: str,
) -> str:
    from app.services.ingestion.pipeline import stable_fingerprint

    return stable_fingerprint(
        "evidence", procurement_id, document_id, page, locator, start, end, text
    )


def document_span(
    text: str, base: int | None, excerpt: str, start: int | None, end: int | None
) -> tuple[int, int] | None:
    """Accept only an exact original span or the legacy local span before strip()."""
    if (
        base is None
        or base < 0
        or start is None
        or start < 0
        or end is None
        or not excerpt.strip()
        or end - start != len(excerpt)
    ):
        return None
    if start >= base and text[start - base : end - base] == excerpt:
        return start, end
    # The old detector did not advance the local start after trimming the prefix.
    # Never search for the nearest occurrence: multiple paragraphs can be identical.
    pos = start
    if not text.startswith(excerpt, pos):
        while pos < len(text) and text[pos].isspace():
            pos += 1
    if not text.startswith(excerpt, pos):
        return None
    return base + pos, base + pos + len(excerpt)


async def reconcile_evidence_offsets(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    apply: bool = False,
    backup: BackupReceipt | None = None,
    maintenance_owner: str | None = None,
    resume_id: UUID | None = None,
) -> dict[str, Any]:
    """One fenced transaction, preserving evidence IDs, text and linked conclusions."""
    if resume_id:
        raise ValueError("O reparo de posições é atômico e não aceita retomada.")
    if apply:
        if not backup or not maintenance_owner:
            raise ValueError("reparo exige backup verificado e manutenção exclusiva")
        await run_blocking_maintenance(
            lambda: backup.verify(settings.database_url, maintenance_owner)
        )
    counts: Counter[str] = Counter()
    seen: set[str] = set()
    query = (
        select(
            Evidence,
            DocumentChunk,
            Document.source_record_id,
            (Document.procurement_id == Evidence.procurement_id)
            & (
                func.substr(
                    Document.extracted_text,
                    DocumentChunk.start_offset + 1,
                    func.length(DocumentChunk.text),
                )
                == DocumentChunk.text
            ),
        )
        .join(DocumentChunk, Evidence.document_chunk_id == DocumentChunk.id)
        .join(Document, DocumentChunk.document_id == Document.id)
        .order_by(Evidence.id)
        .execution_options(yield_per=100)
    )
    async with sessions() as session, session.begin():
        if apply and maintenance_owner:
            session.info["maintenance_owner"] = maintenance_owner
            await fence_maintenance(session, maintenance_owner)
        async for proof, chunk, source_id, matches in await session.stream(query):
            counts["examined"] += 1
            span = document_span(
                chunk.text,
                chunk.start_offset,
                proof.text_excerpt,
                proof.start_offset,
                proof.end_offset,
            )
            if not matches or proof.document_id != chunk.document_id or span is None:
                counts["review"] += 1
                continue
            if span == (proof.start_offset, proof.end_offset):
                counts["correct"] += 1
                continue
            key = evidence_fingerprint(
                proof.procurement_id,
                chunk.document_id,
                proof.page_number,
                proof.locator,
                span[0],
                span[1],
                proof.text_excerpt,
            )
            if key in seen or await session.scalar(
                select(Evidence.id).where(Evidence.fingerprint == key, Evidence.id != proof.id)
            ):
                counts["review"] += 1
                continue
            seen.add(key)
            counts["repairable"] += 1
            if not apply:
                continue
            session.add(
                FieldChange(
                    entity_type="evidence",
                    entity_id=proof.id,
                    parent_type="procurement",
                    parent_id=proof.procurement_id,
                    field_name="text_offsets",
                    previous_value={
                        "start": proof.start_offset,
                        "end": proof.end_offset,
                        "fingerprint": proof.fingerprint,
                    },
                    received_value={"start": span[0], "end": span[1], "fingerprint": key},
                    decision="integrity_repair",
                    applied=True,
                    source="evidence-offsets-v1",
                    evidence_id=proof.id,
                    source_record_id=proof.source_record_id or source_id,
                    observed_at=proof.collected_at,
                )
            )
            proof.start_offset, proof.end_offset = span
            proof.fingerprint = key
            counts["repaired"] += 1
        if apply and maintenance_owner:
            await session.flush()
            await fence_maintenance(session, maintenance_owner)
    return {
        "applied": apply,
        **{k: counts[k] for k in ("examined", "correct", "repairable", "review", "repaired")},
    }
