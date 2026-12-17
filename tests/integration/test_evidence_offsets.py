"""Legacy citation repair must be reversible, literal and idempotent."""

import asyncio
import sqlite3
from contextlib import closing

import pytest
from sqlalchemy import select

from app.config import Settings
from app.models import Document, DocumentChunk, Evidence, FieldChange
from app.services.backups import create_backup
from app.services.evidence_offsets import document_span, reconcile_evidence_offsets
from app.services.maintenance import exclusive_maintenance
from tests.integration.test_api_leads import _full_graph


def test_document_span_never_searches_for_a_different_occurrence():
    assert document_span("Ato.\n Ato.", 30, "Ato.", 4, 8) == (36, 40)
    assert document_span("Ato.\n Ato.", 30, "Ato.", 36, 40) == (36, 40)
    assert document_span("Ato.\n Ato.", 30, "Ato.", 1, 5) is None
    assert document_span("Ato.", 30, "Ato.", 0, 10) is None
    assert document_span("Ato.", None, "Ato.", 0, 4) is None


async def test_repair_uses_verified_backup_and_keeps_evidence_identity(database, tmp_path):
    settings = Settings(
        _env_file=None,
        database_url=str(database.engine.url),
        document_storage_path=tmp_path / "docs",
        raw_data_storage_path=tmp_path / "raw",
    )
    with closing(sqlite3.connect(database.engine.url.database)) as conn, conn:
        conn.execute("create table alembic_version (version_num varchar(64) primary key)")
        conn.execute("insert into alembic_version values ('0035_federal_legacy_lookup')")
    ids = await _full_graph(database)
    async with database.sessions.begin() as session:
        document = await session.get_one(Document, ids.document)
        proof = (await session.scalars(select(Evidence))).one()
        original_id, text = proof.id, proof.text_excerpt
        body = "Ata.\n  " + text
        document.extracted_text = "Introdução.\n" + body
        base = document.extracted_text.index(body)
        chunk = DocumentChunk(
            document_id=document.id,
            text=body,
            sequence=1,
            page_number=7,
            start_offset=base,
            end_offset=base + len(body),
        )
        session.add(chunk)
        await session.flush()
        proof.document_chunk_id = chunk.id
        proof.start_offset = 4
        proof.end_offset = 4 + len(text)
    with pytest.raises(ValueError, match="backup"):
        await reconcile_evidence_offsets(database.sessions, settings, apply=True)
    impact = await reconcile_evidence_offsets(database.sessions, settings)
    assert impact["repairable"] == 1 and not impact["repaired"]
    async with exclusive_maintenance(database.sessions) as owner:
        backup = await asyncio.to_thread(create_backup, settings, maintenance_owner=owner)
        applied = await reconcile_evidence_offsets(
            database.sessions, settings, apply=True, backup=backup, maintenance_owner=owner
        )
        assert applied["repaired"] == 1
    after = await reconcile_evidence_offsets(database.sessions, settings)
    assert after["correct"] == 1 and not after["repairable"]
    async with database.sessions() as session:
        proof = await session.get_one(Evidence, original_id)
        document = await session.get_one(Document, ids.document)
        assert (
            document.extracted_text[proof.start_offset : proof.end_offset]
            == proof.text_excerpt
            == text
        )
        change = (
            await session.scalars(select(FieldChange).where(FieldChange.evidence_id == original_id))
        ).one()
        assert change.previous_value["start"] == 4
        assert change.received_value["start"] == base + 7
