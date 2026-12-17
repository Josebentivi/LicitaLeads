"""Regressões financeiras 06 a 09. Usar exclusivamente o banco temporário das fixtures."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from sqlalchemy import select

from app.config import get_settings
from app.models import Contract, Payment, Procurement
from app.repositories.contracts import ContractRepository
from app.services.company_overview import dossier_periods
from app.services.flow_reconciliation import inspect_links
from app.services.ingestion.payment_import import PaymentImportErrorList, PaymentImportService
from app.services.participation_reconciliation import IntegrityReport

FORNECEDOR = "00000000000191"
ORGAO = "11222333000181"


async def _contrato(database):
    async with database.sessions() as session, session.begin():
        contrato = Contract(
            source="pncp",
            external_id="contrato-de-teste",
            fingerprint="a" * 64,
            contract_number="A",
            process_number="PROC1",
            agency_cnpj=ORGAO,
            supplier_cnpj=FORNECEDOR,
            global_value=Decimal("100.00"),
            year=2026,
            valid_from=datetime(2026, 1, 1, tzinfo=UTC),
            valid_until=datetime(2026, 12, 31, tzinfo=UTC),
        )
        session.add(contrato)
        await session.flush()
        return contrato.id


async def _importar(database, conteudo):
    servico = PaymentImportService(session_factory=database.sessions)
    try:
        return await servico.import_bytes(
            json.dumps(conteudo).encode(), filename="teste.json", source_name="Portal de teste"
        )
    finally:
        await servico.aclose()


async def test_06_vinculo_exige_referencias_e_vigencia_coerentes(database):
    await _contrato(database)
    base = {"cnpj": FORNECEDOR, "cnpj_orgao": ORGAO, "valor": "100,00"}
    # Cada linha contradiz um dado do único contrato existente.
    registros = [
        dict(base, documento="OB1", contrato="B", processo="PROC1"),
        dict(base, documento="OB2", processo="PROC1", data="2025-01-01"),
        dict(base, documento="OB3", contrato="A", processo="OUTRO", data="2026-05-01"),
    ]
    await _importar(database, registros)
    async with database.sessions() as session:
        pagamentos = (await session.scalars(select(Payment))).all()
        assert len(pagamentos) == 3
        vinculados = [p.document_number for p in pagamentos if p.contract_id is not None]
        assert vinculados == []
        assert all(p.requires_manual_review for p in pagamentos)


async def test_07_anulacao_nao_compoe_valor_pago(database):
    contrato_id = await _contrato(database)
    base = {"cnpj": FORNECEDOR, "cnpj_orgao": ORGAO, "contrato": "A", "data": "2026-03-01"}
    await _importar(
        database,
        [
            dict(base, documento="OB4", valor="30,00", fase="Pagamento", situacao="Pago"),
            dict(
                base, documento="OB5", valor="70,00", fase="Pagamento cancelado", situacao="Anulado"
            ),
        ],
    )
    async with database.sessions() as session:
        contrato = await session.get_one(Contract, contrato_id)
        resumo = await ContractRepository(session).payment_summary(contrato)
        assert resumo["paid_value"] == 30
        assert resumo["payment_count"] == 1
        assert resumo["status"] == "parcial"


async def test_08_data_civil_preservada_no_ano_do_dossie(database):
    await _importar(database, [{"cnpj": FORNECEDOR, "data": "01/01/2026", "valor": "10,00"}])
    # A virada do ano torna visível o deslocamento de três horas em Brasília.
    periodos = dossier_periods("ano", "America/Sao_Paulo", today=date(2026, 12, 16))
    async with database.sessions() as session:
        anos = [
            periodo.key
            for periodo in periodos
            if await session.scalar(
                select(Payment.id).where(periodo.condition(Payment.payment_date))
            )
        ]
        assert anos == ["2026"]


async def test_09_json_desconhecido_nao_simula_lista_vazia(database):
    # Uma lista de pagamentos reconhecida pode estar vazia. Uma mensagem de erro não é uma lista.
    entradas = [
        {"erro": "Fonte indisponível"},
        {"pagamentos": [{"cnpj": FORNECEDOR, "valor": "10,00"}]},
    ]
    ignoradas = []
    for entrada in entradas:
        try:
            resumo = await _importar(database, entrada)
        except PaymentImportErrorList:
            continue
        # Também aceita a implementação futura de um alias explícito para "pagamentos".
        if not resumo.errors and not (resumo.created and "pagamentos" in entrada):
            ignoradas.append(next(iter(entrada)))
    assert ignoradas == []


async def test_referencias_pncp_e_dia_final_do_contrato(database):
    contrato_id = await _contrato(database)
    async with database.sessions() as session, session.begin():
        contrato = await session.get_one(Contract, contrato_id)
        contrato.pncp_control_number = "PNCP-CONTRATO"
        contrato.procurement_control_number = "PNCP-COMPRA"
        # O PNCP publica a data final da vigência à meia-noite local.
        contrato.valid_until = datetime(2026, 12, 31, 3, tzinfo=UTC)
    base = {
        "cnpj": FORNECEDOR,
        "valor": "10,00",
        "processo": "PROC1",
        "data": "2026-12-31T23:59:59-03:00",
    }
    oficial = dict(base, contract_control_number="PNCP-CONTRATO")
    resumo = await _importar(
        database,
        [
            dict(base, documento="por-processo"),
            dict(oficial, documento="oficial", contrato="A"),
            dict(oficial, documento="outro-contrato", contrato="B"),
            dict(oficial, documento="outra-compra", procurement_control_number="OUTRA"),
            dict(base, documento="sem-data", data=None),
            dict(base, documento="expirado", data="2027-01-01T00:00:00-03:00"),
        ],
    )
    assert (resumo.linked, resumo.unlinked) == (2, 4)
    async with database.sessions() as session:
        vinculados = await session.scalars(
            select(Payment.document_number).where(Payment.contract_id == contrato_id)
        )
        assert set(vinculados) == {"por-processo", "oficial"}


async def test_estornos_e_anulacoes_ficam_no_historico_fora_do_total(database):
    contrato_id = await _contrato(database)
    base = {"cnpj": FORNECEDOR, "contrato": "A", "data": "02/03/2026", "valor": "10,00"}
    linhas = [
        dict(base, situacao="Anulado"),
        dict(base, situacao="CANCELADA"),
        dict(base, situacao="Estorno de pagamento"),
        dict(base, fase="Pagamento cancelado"),
        dict(base, fase="Pagamento pendente"),
    ]
    resumo = await _importar(database, linhas)
    assert resumo.linked == len(linhas)
    async with database.sessions() as session:
        repositorio = ContractRepository(session)
        contrato = await session.get_one(Contract, contrato_id)
        dados = await repositorio.payment_summary(contrato)
        assert dados["payment_count"] == 0
        assert dados["paid_value"] is None
        assert await repositorio.payment_total(contrato_id) == 0


async def test_sem_cnpj_nao_vincula_compra_na_importacao_ou_na_reconciliacao(database):
    async with database.sessions() as session, session.begin():
        session.add(
            Procurement(
                source="pncp",
                external_id="compra",
                pncp_control_number="PNCP-COMPRA",
                fingerprint="b" * 64,
            )
        )
    linha = {"fornecedor": "Loja", "valor": "20", "numero_controle_pncp_compra": "PNCP-COMPRA"}
    await _importar(database, [linha])
    async with database.sessions() as session:
        pagamento = (await session.scalars(select(Payment))).one()
        assert pagamento.procurement_control_number == "PNCP-COMPRA"
        assert pagamento.procurement_id is None and pagamento.match_status == "unlinked"
        relatorio = IntegrityReport()
        await inspect_links(
            session, pagamento, "payment", apply=False, report=relatorio, settings=get_settings()
        )
        assert "links_requiring_repair" not in relatorio.totals


async def test_json_exige_lista_unica_e_preserva_vazio_explicito(database):
    for entrada in ({}, {"payments": [], "items": []}, {"erro": "falha", "items": []}):
        with pytest.raises(PaymentImportErrorList):
            await _importar(database, entrada)
    for entrada in ([], {"items": []}, {"payments": []}):
        resumo = await _importar(database, entrada)
        assert resumo.crawl_run_id and not resumo.created and not resumo.errors
    resumo = await _importar(
        database,
        {"pagamentos": [{"cnpj": FORNECEDOR, "valor": valor} for valor in ("5", "NaN")]},
    )
    assert resumo.created == 1
    assert [erro.row for erro in resumo.errors] == [2]
