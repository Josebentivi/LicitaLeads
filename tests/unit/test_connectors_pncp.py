from __future__ import annotations

import asyncio
from datetime import date
from types import SimpleNamespace

import httpx
import pytest

from app.connectors import DataAvailability, ProcurementFilters
from app.connectors.base import RawContract
from app.connectors.continuation import ResponseReplay
from app.connectors.http import AsyncHTTPClient, ConnectorHTTPError
from app.connectors.pncp import PNCPConnector, parse_pncp_external_id
from app.services.procurement_search import ObjectScope


def _settings() -> SimpleNamespace:
    return SimpleNamespace(
        pncp_base_url="https://pncp.test/api/consulta/v1",
        pncp_integration_base_url="https://pncp.test/api/pncp/v1",
        default_modalities=["pregao_eletronico"],
        default_lookback_days=30,
        timezone="America/Sao_Paulo",
        http_max_retries=0,
        http_max_concurrency=2,
        http_min_request_interval_seconds=0,
    )


async def test_detail_throttle_is_scoped_across_records_without_throttling_items():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(429))
    ) as raw:
        http = AsyncHTTPClient(_settings(), client=raw)
        connector = PNCPConnector(_settings(), http_client=http)
        result = await connector.fetch_procurement("12345678000199-1-000001/2026")
        assert result.availability is DataAvailability.TEMPORARY_ERROR
        state = http._scope_pacing[("https://pncp.test/", "pncp.procurement_detail")]
        assert state.interval == 0.5
        assert http._origin_pacing["https://pncp.test/"].interval == 0
        assert http._origin_pacing["https://pncp.test/"].cooldown_until > 0


@pytest.mark.parametrize(
    "conflict",
    [
        {"orgaoEntidade": {"cnpj": "00000000000191"}},
        {"anoCompra": 2025},
        {"sequencialCompra": 2},
        {"numeroControlePNCP": "12345678000199-2-000001/2026"},
    ],
)
async def test_pncp_rejects_conflicting_detail_fields_and_keeps_the_response(conflict):
    control = "12345678000199-1-000001/2026"
    payload = {"numeroControlePNCP": control, **conflict}
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    ) as client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        detail = await connector.fetch_procurement(control)
    assert detail.availability is DataAvailability.TEMPORARY_ERROR
    assert detail.data is None
    assert detail.raw_records[0].raw_payload == payload


async def test_pncp_accepts_matching_composite_detail_without_control_number():
    payload = {
        "orgaoEntidade": {"cnpj": "12.345.678/0001-99"},
        "anoCompra": "2026",
        "sequencialCompra": "000001",
    }
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    ) as client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        detail = await connector.fetch_procurement("12345678000199:2026:1")
    assert detail.is_complete
    assert detail.data.external_id == "12345678000199:2026:1"


@pytest.mark.parametrize("error", [None, 404, 422], ids=["wrong-item", "404", "422"])
async def test_pncp_failed_item_keeps_other_awards_without_certifying_the_list(error):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/itens"):
            return httpx.Response(
                200, json=[{"numeroItem": i, "temResultado": True} for i in (1, 2)]
            )
        if request.url.path.endswith("/2/resultados") and error:
            return httpx.Response(error, text="conteúdo remoto que não deve constar do diagnóstico")
        # O segundo item devolve, indevidamente, o resultado do primeiro.
        return httpx.Response(200, json=[{"numeroItem": 1, "niFornecedor": "04252011000110"}])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        results = await connector.fetch_results("12345678000199-1-000001/2026")
    assert results.is_available and results.partial and not results.is_complete
    assert [row.item_number for row in results.data] == ["1"]
    assert results.http_error_status == error
    if error:
        assert f"HTTP {error}" in results.diagnostic
        assert "conteúdo remoto" not in results.diagnostic


async def test_pncp_failed_items_cannot_be_replaced_while_collecting_results():
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(404)

    external_id = "12345678000199-1-000001/2026"
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        items = await connector.fetch_items(external_id)
        results = await connector.fetch_results(external_id)
    assert len(calls) == 1
    assert items.partial and results.partial
    assert items.http_error_status == results.http_error_status == 404


@pytest.mark.asyncio
async def test_pncp_discovery_paginates_filters_and_deduplicates() -> None:
    requests: list[httpx.Request] = []
    row = {
        "numeroControlePNCP": "ABC123450001ZZ-1-000011/2026",
        "anoCompra": 2026,
        "sequencialCompra": 11,
        "numeroCompra": "90008",
        "processo": "0302/2026",
        "objetoCompra": "Aquisição de cadeiras escolares",
        "orgaoEntidade": {
            "cnpj": "ABC123450001ZZ",
            "razaoSocial": "Município de São Luís",
            "esferaId": "M",
            "poderId": "N",
        },
        "unidadeOrgao": {
            "codigoUnidade": "980921",
            "ufSigla": "MA",
            "municipioNome": "São Luís",
            "codigoIbge": "2111300",
        },
        "modalidadeId": 6,
        "modalidadeNome": "Pregão - Eletrônico",
        "valorTotalEstimado": 1000.25,
        "srp": True,
        "amparoLegal": {"codigo": 1, "nome": "Lei 14.133/2021, art. 75, inciso I"},
        "dataPublicacaoPncp": "2026-09-15T10:00:00",
        "dataAtualizacaoGlobal": "2026-09-15T11:00:00",
        "situacaoCompraNome": "Divulgada no PNCP",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        page = int(request.url.params["pagina"])
        payload = {
            "data": [row],
            "totalRegistros": 2,
            "totalPaginas": 2,
            "numeroPagina": page,
            "paginasRestantes": 2 - page,
            "empty": False,
        }
        return httpx.Response(200, json=payload, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    http = AsyncHTTPClient(_settings(), client=raw_client)
    connector = PNCPConnector(_settings(), http_client=http)
    result = await connector.discover_procurements(
        ProcurementFilters(
            start_date=date(2026, 9, 15),
            end_date=date(2026, 9, 16),
            uf="ma",
            agency="SAO LUIS",
            keyword="cadeira",
            municipality="sao luis",
            object_scope=ObjectScope.build("cadeiras escolares", government_sphere="M"),
        )
    )

    assert result.availability is DataAvailability.AVAILABLE
    assert len(result.data) == 1
    assert result.data[0].agency_cnpj == "ABC123450001ZZ"
    assert result.data[0].modality_code == 6
    assert result.data[0].is_srp is True
    assert result.data[0].legal_basis == "Lei 14.133/2021, art. 75, inciso I"
    assert result.data[0].publication_at is not None
    assert result.data[0].publication_at.utcoffset().total_seconds() == 0
    assert result.data[0].source_record_ref == result.raw_records[0].record_key
    assert len(result.raw_records) == 2
    assert result.pagination is not None and result.pagination.fetched_pages == 2
    assert all(request.url.params["codigoModalidadeContratacao"] == "6" for request in requests)
    assert requests[0].url.params["dataInicial"] == "20260915"
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_pncp_price_registry_discovery_maps_audited_fields() -> None:
    requests: list[httpx.Request] = []
    row = {
        "numeroControlePNCPAta": "12345678000199-1-000001/2026",
        "numeroControlePNCPCompra": "12345678000199-1-000002/2026",
        "numeroAtaRegistroPreco": "0001",
        "anoAta": 2026,
        "cnpjOrgao": "12345678000199",
        "nomeOrgao": "Órgão de Exemplo",
        "codigoUnidadeOrgao": "980921",
        "objetoContratacao": "Registro de preços de cadeiras",
        "vigenciaInicio": "2026-01-01",
        "vigenciaFim": "2026-12-31",
        "dataAssinatura": "2026-01-01",
        "dataPublicacaoPncp": "2026-01-02T10:00:00",
        "possibilidadeAdesao": True,
        "cancelado": False,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={"data": [row], "totalPaginas": 1, "totalRegistros": 1},
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_price_registries(
        ProcurementFilters(
            start_date=date(2026, 1, 1),
            end_date=date(2026, 1, 31),
            agency_cnpj="12345678000199",
            unit_code="980921",
        )
    )

    assert result.availability is DataAvailability.AVAILABLE
    assert len(result.data) == 1
    registry = result.data[0]
    assert registry.external_id == "12345678000199-1-000001/2026"
    assert registry.pncp_control_number == "12345678000199-1-000001/2026"
    assert registry.linked_pncp_control_number == "12345678000199-1-000002/2026"
    assert registry.registry_number == "0001"
    assert registry.agency_cnpj == "12345678000199"
    assert registry.uasg == "980921"
    assert registry.valid_from is not None and registry.valid_until is not None
    assert registry.allows_adhesion is True
    assert registry.status is None
    assert registry.source_record_ref == result.raw_records[0].record_key
    assert requests[0].url.params["dataInicial"] == "20260101"
    assert requests[0].url.params["cnpj"] == "12345678000199"
    assert requests[0].url.params["codigoUnidadeAdministrativa"] == "980921"
    assert "codigoModalidadeContratacao" not in requests[0].url.params

    items = await connector.fetch_price_registry_items(registry.external_id)
    assert items.availability is DataAvailability.NOT_SUPPORTED
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_pncp_partial_pagination_does_not_claim_empty_data() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["pagina"])
        if page == 1:
            return httpx.Response(
                200,
                json={
                    "data": [],
                    "totalRegistros": 1,
                    "totalPaginas": 2,
                    "numeroPagina": 1,
                    "paginasRestantes": 1,
                },
                request=request,
            )
        return httpx.Response(503, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_procurements(
        ProcurementFilters(
            start_date=date(2026, 9, 15),
            end_date=date(2026, 9, 16),
            uf="MA",
        )
    )

    assert result.availability is DataAvailability.TEMPORARY_ERROR
    assert len(result.raw_records) == 1
    assert result.data == []
    await raw_client.aclose()


@pytest.mark.parametrize("code", [403, 404, 422])
async def test_pncp_http_error_in_procurement_discovery_keeps_status(code):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(code, text="conteúdo remoto"))
    ) as client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        result = await connector.discover_procurements(
            ProcurementFilters(modalities=["pregao_eletronico", "dispensa"])
        )
    assert result.partial and not result.is_complete
    assert result.availability is (
        DataAvailability.ACCESS_RESTRICTED if code == 403 else DataAvailability.TEMPORARY_ERROR
    )
    assert result.http_error_status == code
    assert f"HTTP {code}" in result.diagnostic
    assert "conteúdo remoto" not in result.diagnostic


@pytest.mark.asyncio
async def test_pncp_no_content_is_empty_not_a_decode_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(204, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_procurements(
        ProcurementFilters(
            start_date=date(2026, 10, 26),
            end_date=date(2026, 10, 26),
            uf="MA",
            modalities=["pregao_eletronico"],
        )
    )

    assert result.availability is DataAvailability.EMPTY
    assert result.data == []
    assert (
        result.diagnostic == "no procurements matched the official response and client-side filters"
    )
    assert len(result.raw_records) == 1
    assert result.raw_records[0].http_status == 204
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_pncp_html_service_error_is_temporary() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            503,
            text="<html>No server is available</html>",
            headers={"content-type": "text/html"},
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_procurements(
        ProcurementFilters(
            start_date=date(2026, 10, 26),
            end_date=date(2026, 10, 26),
            uf="MA",
            modalities=["pregao_eletronico"],
        )
    )

    assert result.availability is DataAvailability.TEMPORARY_ERROR
    assert result.data == []
    assert "temporary official source error" in (result.diagnostic or "")
    assert "503" in (result.diagnostic or "")
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_pncp_returns_only_awarded_legal_entities_as_participants() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/itens"):
            return httpx.Response(
                200,
                json=[
                    {"numeroItem": 1, "descricao": "Item", "temResultado": True},
                    {"numeroItem": 2, "descricao": "Sem resultado", "temResultado": False},
                ],
                request=request,
            )
        if path.endswith("/itens/1/resultados"):
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroItem": 1,
                        "sequencialResultado": 1,
                        "niFornecedor": "ABC123450001ZZ",
                        "tipoPessoaId": "PJ",
                        "nomeRazaoSocialFornecedor": "Empresa vencedora Ltda.",
                        "valorTotalHomologado": 900,
                        "situacaoCompraItemResultadoNome": "Informado",
                    },
                    {
                        "numeroItem": 1,
                        "sequencialResultado": 2,
                        "niFornecedor": "12345678901",
                        "tipoPessoaId": "PF",
                        "nomeRazaoSocialFornecedor": "Pessoa física",
                        "situacaoCompraItemResultadoNome": "Informado",
                    },
                ],
                request=request,
            )
        raise AssertionError(f"unexpected request {request.url}")

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    participants = await connector.fetch_participants("ABC123450001ZZ-1-000011/2026")

    assert participants.availability is DataAvailability.AVAILABLE
    assert len(participants.data) == 1
    assert participants.data[0].company_cnpj == "ABC123450001ZZ"
    assert participants.data[0].participation_role == "awarded"
    assert "not a complete bidder list" in (participants.diagnostic or "")
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_pncp_negative_values_and_zero_rank_are_treated_as_unavailable() -> None:
    """Invalid source values never violate the canonical nonnegative invariants."""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/contratacoes/publicacao"):
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "numeroControlePNCP": "12345678000195-1-000001/2026",
                            "anoCompra": 2026,
                            "sequencialCompra": 1,
                            "orgaoEntidade": {"cnpj": "12345678000195"},
                            "unidadeOrgao": {"ufSigla": "MA"},
                            "modalidadeId": 6,
                            "modalidadeNome": "Pregão - Eletrônico",
                            "valorTotalEstimado": -0.0001,
                        }
                    ],
                    "totalPaginas": 1,
                    "totalRegistros": 1,
                },
                request=request,
            )
        if path.endswith("/itens"):
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroItem": 1,
                        "descricao": "Item com valores inválidos",
                        "quantidade": -1,
                        "valorUnitarioEstimado": -0.0001,
                        "valorTotal": -0.0001,
                        "temResultado": True,
                    }
                ],
                request=request,
            )
        if path.endswith("/itens/1/resultados"):
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroItem": 1,
                        "sequencialResultado": 1,
                        "niFornecedor": "12345678000195",
                        "tipoPessoaId": "PJ",
                        "nomeRazaoSocialFornecedor": "Empresa Exemplo Ltda.",
                        "valorTotalHomologado": -5,
                        "ordemClassificacaoSrp": 0,
                        "situacaoCompraItemResultadoNome": "Informado",
                    }
                ],
                request=request,
            )
        raise AssertionError(f"unexpected request {request.url}")

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    discovery = await connector.discover_procurements(
        ProcurementFilters(start_date=date(2026, 1, 1), end_date=date(2026, 1, 31))
    )
    items = await connector.fetch_items("12345678000195-1-000001/2026")
    results = await connector.fetch_results("12345678000195-1-000001/2026")

    assert discovery.data[0].estimated_value is None
    assert items.data[0].quantity is None
    assert items.data[0].estimated_unit_value is None
    assert items.data[0].estimated_total_value is None
    assert results.data[0].total_value is None
    assert results.data[0].rank is None
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_pncp_events_are_not_confused_with_technical_history() -> None:
    http = AsyncHTTPClient(_settings())
    connector = PNCPConnector(_settings(), http_client=http)
    result = await connector.fetch_events("ABC123450001ZZ-1-000011/2026")

    assert result.availability is DataAvailability.NOT_SUPPORTED
    assert result.data == []
    await http.aclose()


def test_parse_pncp_external_id_accepts_alphanumeric_cnpj() -> None:
    reference = parse_pncp_external_id("ABC123450001ZZ-1-000011/2026")

    assert reference.cnpj == "ABC123450001ZZ"
    assert reference.year == 2026
    assert reference.sequence == 11


@pytest.mark.asyncio
@pytest.mark.parametrize("bare_list", [False, True], ids=["envelope", "list"])
async def test_pncp_contract_discovery_maps_contract_and_provenance(bare_list: bool) -> None:
    row = {
        "numeroControlePNCP": "contract-control-1",
        "numeroControlePncpCompra": "12345678000199-1-000001/2026",
        "numeroControlePncpAta": "ata-control-1",
        "numeroContratoEmpenho": "0001",
        "anoContrato": 2026,
        "sequencialContrato": 1,
        "processo": "90001/2026",
        "orgaoEntidade": {"cnpj": "12345678000199", "razaoSocial": "Orgao de Exemplo"},
        "unidadeOrgao": {"codigoUnidade": "980921"},
        "objetoContrato": "Contrato de cadeiras",
        "dataAssinatura": "2026-09-15",
        "dataPublicacaoPncp": "2026-09-15T10:00:00",
        "dataVigenciaInicio": "2026-09-15",
        "dataVigenciaFim": "2027-09-15",
        "valorInicial": 1000,
        "valorGlobal": 1000,
        "valorAcumulado": 800,
        "frutoAdesao": False,
        "niFornecedor": "00000000000191",
        "nomeRazaoSocialFornecedor": "Empresa Contratada Ltda.",
    }
    payload = (
        [row]
        if bare_list
        else {
            "data": [row],
            "totalRegistros": 1,
            "totalPaginas": 1,
            "numeroPagina": 1,
            "paginasRestantes": 0,
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_contracts(
        ProcurementFilters(
            start_date=date(2026, 9, 15), end_date=date(2026, 9, 16), agency_cnpj="12345678000199"
        )
    )

    assert result.availability is DataAvailability.AVAILABLE
    assert result.data[0].contract_number == "0001"
    assert result.data[0].agency_name == "Orgao de Exemplo"
    assert result.data[0].procurement_control_number == "12345678000199-1-000001/2026"
    assert result.data[0].price_registry_control_number == "ata-control-1"
    assert result.data[0].supplier_cnpj == "00000000000191"
    assert result.data[0].global_value == 1000
    assert result.data[0].source_record_ref == result.raw_records[0].record_key
    assert result.is_complete and result.pagination.total_records == 1
    await raw_client.aclose()


@pytest.mark.parametrize(
    ("discovery_kind", "path"),
    [("publication", "/contratos"), ("update", "/contratos/atualizacao")],
)
async def test_pncp_contract_discovery_treats_http_204_as_complete_empty(
    discovery_kind: str, path: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/consulta/v1" + path
        assert request.url.params["pagina"] == "1"
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw_client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
        )
        result = await connector.discover_contracts(
            ProcurementFilters(
                start_date=date(2026, 9, 15),
                end_date=date(2026, 9, 16),
                agency_cnpj="00000000000191",
                discovery_kind=discovery_kind,
            )
        )

    assert result.availability is DataAvailability.EMPTY
    assert result.data == []
    assert result.is_complete
    assert result.pagination.total_records == 0
    assert result.pagination.fetched_pages == 1
    assert len(result.raw_records) == 1
    assert result.raw_records[0].http_status == 204
    assert result.raw_records[0].raw_payload == []


@pytest.mark.parametrize("discovery_kind", ["publication", "update"])
@pytest.mark.parametrize("valid_count,invalid_count", [(1, 1), (0, 2), (1, 0), (0, 0)])
async def test_contract_discovery_retains_rows_but_rejects_incomplete_coverage(
    discovery_kind, valid_count, invalid_count
):
    valid = {
        "numeroControlePNCP": "00000000000191-2-000001/2026",
        "numeroContratoEmpenho": "0001",
        "anoContrato": 2026,
        "sequencialContrato": 1,
        "orgaoEntidade": {"cnpj": "00000000000191"},
    }
    rows = [valid] * valid_count + [{"numeroContratoEmpenho": "sem-identidade"}] * invalid_count
    payload = {
        "data": rows,
        "totalRegistros": len(rows),
        "totalPaginas": 1,
        "numeroPagina": 1,
        "paginasRestantes": 0,
    }
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    ) as raw_client:
        connector = PNCPConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
        )
        result = await connector.discover_contracts(
            ProcurementFilters(
                start_date=date(2026, 9, 15),
                end_date=date(2026, 9, 16),
                agency_cnpj="00000000000191",
                discovery_kind=discovery_kind,
            )
        )
    assert len(result.data) == valid_count
    assert result.raw_records[0].raw_payload == payload
    assert result.partial is bool(invalid_count)
    assert result.is_complete is (not bool(invalid_count))
    assert not result.pagination.truncated  # invalid source rows are not a collection limit
    assert result.availability is (
        DataAvailability.AVAILABLE
        if valid_count
        else DataAvailability.TEMPORARY_ERROR
        if invalid_count
        else DataAvailability.EMPTY
    )
    if valid_count:
        assert result.data[0].source_record_ref == result.raw_records[0].record_key
    if invalid_count:
        assert f"{invalid_count} contract row(s) without official identity" in result.diagnostic


@pytest.mark.asyncio
async def test_pncp_contract_terms_are_mapped() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "sequencialTermoContrato": 1,
                        "numeroTermoContrato": "1",
                        "tipoTermoContratoNome": "Aditivo de valor",
                        "dataAssinatura": "2026-09-15",
                        "dataPublicacaoPncp": "2026-09-15T10:00:00",
                        "valorAcrescido": 100,
                        "dataVigenciaFim": "2027-09-15",
                        "objetoTermoContrato": "Acrescimo",
                    }
                ],
                "totalPaginas": 1,
            },
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.fetch_contract_terms(
        RawContract(
            source="pncp",
            external_id="contract-control-1",
            agency_cnpj="12345678000199",
            year=2026,
            sequence=1,
        )
    )

    assert result.availability is DataAvailability.AVAILABLE
    assert result.data[0].term_type == "Aditivo de valor"
    assert result.data[0].value_delta == 100
    await raw_client.aclose()


def _term_contract() -> RawContract:
    return RawContract(
        source="pncp",
        external_id="12345678000199-2-000001/2026",
        pncp_control_number="12345678000199-2-000001/2026",
        agency_cnpj="12345678000199",
        year=2026,
        sequence=1,
    )


@pytest.mark.parametrize(
    ("terms_status", "detail_body"),
    [(404, {"status": 410, "message": "O contrato/empenho informado foi excluído."}), (410, "")],
    ids=["terms-not-found-with-json-evidence", "terms-gone-without-body"],
)
@pytest.mark.parametrize("legacy_identifier", [False, True])
async def test_pncp_confirms_contract_removal_and_returns_non_retracting_term_evidence(
    terms_status: int, detail_body: dict[str, object] | str, legacy_identifier: bool
) -> None:
    detail_path = "/api/pncp/v1/orgaos/12345678000199/contratos/2026/1"
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == detail_path + "/termos":
            return httpx.Response(terms_status)
        assert request.url.path == detail_path
        if isinstance(detail_body, dict):
            return httpx.Response(410, json=detail_body)
        return httpx.Response(410, text=detail_body)

    async def unexpected_checkpoint(*args) -> None:
        pytest.fail("HTTP errors must not be saved as a replayable official page")

    contract = _term_contract()
    if legacy_identifier:
        contract = contract.model_copy(
            update={"pncp_control_number": None, "external_id": "12345678000199:2026:1"}
        )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
        http = AsyncHTTPClient(_settings(), client=raw)
        replay = ResponseReplay(
            http, [], unexpected_checkpoint, unexpected_checkpoint, source="pncp"
        )
        connector = PNCPConnector(_settings(), http_client=http)
        result = await connector.fetch_contract_terms(contract)
        assert [request.url.path for request in requests] == [detail_path + "/termos", detail_path]
        assert dict(requests[1].url.params) == {}
        assert replay.cache == {}
        with pytest.raises(ConnectorHTTPError, match="HTTP 410"):
            await http.request_json("GET", f"https://pncp.test{detail_path}")

    assert result.data == []
    assert result.availability is DataAvailability.NOT_PUBLISHED
    assert not result.partial
    assert not result.is_complete
    assert "HTTP 410" in (result.diagnostic or "")
    (evidence,) = result.raw_records
    assert evidence.endpoint == f"https://pncp.test{detail_path}"
    assert evidence.http_status == 410
    assert evidence.raw_payload == detail_body
    assert evidence.collected_at == result.collected_at


@pytest.mark.parametrize("detail_status", [200, 404, 503])
async def test_pncp_terms_not_found_without_removal_confirmation_remains_partial(
    detail_status: int,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/termos"):
            return httpx.Response(404)
        return httpx.Response(detail_status, json={"status": detail_status})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
        connector = PNCPConnector(_settings(), http_client=AsyncHTTPClient(_settings(), client=raw))
        result = await connector.fetch_contract_terms(_term_contract())

    assert result.availability is DataAvailability.NOT_PUBLISHED
    assert result.partial
    assert result.raw_records == []


async def test_pncp_terms_gone_after_successful_page_preserves_collected_terms() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/termos")
        if request.url.params["pagina"] == "1":
            return httpx.Response(
                200,
                json={"data": [{"sequencialTermoContrato": 1}], "totalPaginas": 2},
            )
        return httpx.Response(410)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
        connector = PNCPConnector(_settings(), http_client=AsyncHTTPClient(_settings(), client=raw))
        result = await connector.fetch_contract_terms(_term_contract())

    assert result.availability is DataAvailability.AVAILABLE
    assert result.partial
    assert [term.term_number for term in result.data] == ["1"]
    assert [record.http_status for record in result.raw_records] == [200]


@pytest.mark.parametrize(
    "overrides",
    [
        {"sequence": 2},
        {"pncp_control_number": "12345678000199-1-000001/2026"},
        {"pncp_control_number": "12345678000199-3-000001/2026"},
        {"source": "compras_gov"},
    ],
    ids=["mismatched-sequence", "purchase-control", "price-registry-control", "other-source"],
)
async def test_pncp_does_not_confirm_removal_if_header_identity_conflicts(
    overrides: dict[str, object],
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/termos")
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
        connector = PNCPConnector(_settings(), http_client=AsyncHTTPClient(_settings(), client=raw))
        result = await connector.fetch_contract_terms(_term_contract().model_copy(update=overrides))

    assert result.partial
    assert result.raw_records == []


async def test_pncp_does_not_accept_removal_at_a_redirect_destination() -> None:
    detail_path = "/api/pncp/v1/orgaos/12345678000199/contratos/2026/1"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == detail_path + "/termos":
            return httpx.Response(404)
        if request.url.path == detail_path:
            return httpx.Response(307, headers={"Location": "/unrelated"})
        assert request.url.path == "/unrelated"
        return httpx.Response(410)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
        connector = PNCPConnector(_settings(), http_client=AsyncHTTPClient(_settings(), client=raw))
        result = await connector.fetch_contract_terms(_term_contract())

    assert result.partial
    assert result.raw_records == []


@pytest.mark.asyncio
async def test_pncp_unexpected_json_is_not_empty() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"error": "maintenance"}, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    try:
        result = await connector.discover_procurements(
            ProcurementFilters(start_date=date(2026, 1, 1), end_date=date(2026, 1, 2))
        )
    finally:
        await connector.aclose()

    assert result.availability is DataAvailability.TEMPORARY_ERROR
    assert result.data == []
    assert "contract" in (result.diagnostic or "")


@pytest.mark.asyncio
async def test_pncp_repeated_detail_page_is_bounded() -> None:
    row = {"numeroItem": 1, "descricao": "Item"}
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=[row] * 50, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    try:
        result = await asyncio.wait_for(
            connector.fetch_items("12345678000199-1-000001/2026"), timeout=5
        )
    finally:
        await connector.aclose()

    assert calls == 2
    assert result.availability is DataAvailability.AVAILABLE
    assert result.partial is True
    assert len(result.data) == 50
    assert "partial" in (result.diagnostic or "")


@pytest.mark.asyncio
async def test_pncp_empty_object_with_200_is_contract_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={}, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = PNCPConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    try:
        result = await connector.discover_procurements(
            ProcurementFilters(start_date=date(2026, 1, 1), end_date=date(2026, 1, 2))
        )
    finally:
        await connector.aclose()

    assert result.availability is DataAvailability.TEMPORARY_ERROR
