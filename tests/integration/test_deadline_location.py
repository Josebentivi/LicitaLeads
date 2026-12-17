"""Feriados locais exigem a identificação oficial da unidade compradora."""

from datetime import date
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import select

from app.models import Deadline, Procurement, ProcurementSource, SourceRecord
from app.services.deadlines.location import municipality_ibge

from .test_auditoria_dominio import _ata, _detectar


@pytest.mark.parametrize(
    "holiday",
    [
        "",
        "2026-09-17,Outro município,municipal,MA,2105302\n",
        "2026-09-17,UF incompatível,municipal,PI,2111300\n",
        "2025-09-17,Outro ano,municipal,MA,2111300\n",
    ],
)
async def test_csv_without_local_coverage_retains_warning(database, tmp_path, holiday):
    (tmp_path / "holidays.csv").write_text(
        "date,name,scope,uf,municipality_ibge\n" + holiday, encoding="utf-8"
    )
    await _ata(
        database,
        "A licitante Empresa Exemplo LTDA, CNPJ 00.000.000/0001-91, foi inabilitada.",
    )
    await _detectar(database, tmp_path)
    async with database.sessions() as db:
        deadline = (await db.scalars(select(Deadline))).one()
        due = deadline.estimated_deadline_at.astimezone(ZoneInfo("America/Sao_Paulo"))
        assert due.date() == date(2026, 9, 21)
        assert deadline.requires_manual_review
        assert "feriados estaduais/municipais não confirmados" in deadline.calculation_explanation


async def test_compras_row_identity_and_ambiguous_codes(database):
    async with database.sessions() as db, db.begin():
        procurement = Procurement(source="compras_gov", external_id="A", uf="MA", uasg="980921")
        row = {
            "idCompra": "A",
            "unidadeOrgaoCodigoIbge": 2111300,
            "unidadeOrgaoCodigoUnidade": 980921,
        }
        other = {"idCompra": "B", "unidadeOrgaoCodigoIbge": 2105302}
        record = SourceRecord(
            source="compras_gov",
            endpoint="https://exemplo.test/compras",
            raw_payload={"resultado": [other, row]},
            response_hash="1" * 64,
        )
        db.add_all([procurement, record])
        await db.flush()
        db.add(
            ProcurementSource(
                procurement_id=procurement.id,
                source=record.source,
                external_id=procurement.external_id,
                source_record_id=record.id,
            )
        )
        await db.flush()
        assert await municipality_ibge(db, procurement) == "2111300"
        for rows in (
            [other],
            [row, {**other, "idCompra": "A"}],
            [{**row, "unidadeOrgaoCodigoUnidade": 444444}],
            [{**row, "unidadeOrgaoCodigoIbge": "211130"}],
        ):
            record.raw_payload = {"resultado": rows}
            await db.flush()
            assert await municipality_ibge(db, procurement) is None


async def test_ibge_requires_consistent_identifiers_and_agreement_across_sources(database):
    await _ata(database, "Registro de participação na sessão.")
    async with database.sessions() as db, db.begin():
        procurement = (await db.scalars(select(Procurement))).one()
        link = (await db.scalars(select(ProcurementSource))).one()
        record = await db.get_one(SourceRecord, link.source_record_id)
        header = record.raw_payload
        assert await municipality_ibge(db, procurement) == "2111300"
        record.raw_payload = {**header, "sequencialCompra": 2}
        await db.flush()
        assert await municipality_ibge(db, procurement) is None
        record.raw_payload = header
        other = SourceRecord(
            source="compras_gov",
            endpoint="https://exemplo.test/compras",
            raw_payload={
                "numeroControlePNCP": procurement.pncp_control_number,
                "idCompra": "B",
                "unidadeOrgaoCodigoIbge": "2105302",
            },
            response_hash="2" * 64,
        )
        db.add(other)
        await db.flush()
        db.add(
            ProcurementSource(
                procurement_id=procurement.id,
                source=other.source,
                external_id="B",
                source_record_id=other.id,
            )
        )
        await db.flush()
        assert await municipality_ibge(db, procurement) is None
