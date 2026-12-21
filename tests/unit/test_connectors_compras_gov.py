from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import httpx
import pytest

from app.connectors import DataAvailability, ProcurementFilters
from app.connectors.compras_gov import ComprasGovConnector
from app.connectors.http import AsyncHTTPClient
from app.services.procurement_search import ObjectScope


def _settings() -> SimpleNamespace:
    return SimpleNamespace(
        compras_gov_base_url="https://compras.test",
        default_modalities=["pregao_eletronico"],
        default_lookback_days=30,
        timezone="America/Sao_Paulo",
        http_max_retries=0,
        http_max_concurrency=2,
        http_min_request_interval_seconds=0,
    )


def test_compras_item_summary_comes_from_the_separate_published_field() -> None:
    connector = ComprasGovConnector(_settings())
    row = {"numeroItemPncp": 1, "descricaodetalhada": "Frasco de 1 litro"}

    item = connector._map_item(row, "compra-1", "https://compras.test/itens")
    assert item.description == item.detailed_description == "Frasco de 1 litro"
    assert item.summary_description is None

    item = connector._map_item(
        {**row, "descricaoResumida": "Detergente"}, "compra-1", "https://compras.test/itens"
    )
    assert item.summary_description == "Detergente"
    assert item.detailed_description == "Frasco de 1 litro"


@pytest.mark.asyncio
async def test_compras_discovery_uses_own_modality_domain_and_paginates() -> None:
    requests: list[httpx.Request] = []
    row = {
        "idCompra": "98092105900012026",
        "numeroControlePNCP": "ABC123450001ZZ-1-000001/2026",
        "anoCompraPncp": 2026,
        "sequencialCompraPncp": 1,
        "orgaoEntidadeCnpj": "ABC123450001ZZ",
        "orgaoEntidadeRazaoSocial": "Município de São Luís",
        "orgaoEntidadeEsferaId": "M",
        "unidadeOrgaoCodigoUnidade": "980921",
        "unidadeOrgaoNomeUnidade": "Prefeitura de São Luís",
        "unidadeOrgaoUfSigla": "MA",
        "unidadeOrgaoMunicipioNome": "São Luís",
        "numeroCompra": "90001",
        "modalidadeIdPncp": 6,
        "codigoModalidade": 5,
        "modalidadeNome": "Pregão - Eletrônico",
        "objetoCompra": "Aquisição de cadeiras",
        "srp": False,
        "amparoLegalNome": "Lei 14.133/2021, art. 74, inciso III",
        "dataPublicacaoPncp": "2026-09-15T10:00:00",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        page = int(request.url.params["pagina"])
        return httpx.Response(
            200,
            json={
                "resultado": [row],
                "totalRegistros": 2,
                "totalPaginas": 2,
                "paginasRestantes": 2 - page,
            },
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_procurements(
        ProcurementFilters(
            start_date=date(2026, 9, 15),
            end_date=date(2026, 9, 16),
            uf="MA",
            modalities=["pregao_eletronico", "leilao_eletronico"],
            page_size=1,
            object_scope=ObjectScope.build("cadeiras", government_sphere="M"),
        )
    )

    assert result.availability is DataAvailability.AVAILABLE
    assert result.unsupported_modalities == ["leilao_eletronico"]
    assert len(result.data) == 1
    assert result.data[0].modality_code == 5
    assert result.data[0].is_srp is False
    assert result.data[0].legal_basis == "Lei 14.133/2021, art. 74, inciso III"
    assert result.data[0].pncp_control_number == "ABC123450001ZZ-1-000001/2026"
    assert len(requests) == 2
    assert all(request.url.params["codigoModalidade"] == "5" for request in requests)
    assert requests[0].url.params["dataPublicacaoPncpInicial"] == "2026-09-15"
    await raw_client.aclose()


@pytest.mark.parametrize(
    ("modalities", "retained", "unclassified"),
    [
        (["concorrencia_eletronica"], {"1", "3"}, 1),
        (["concorrencia_presencial"], {"2"}, 1),
        (["concorrencia_eletronica", "concorrencia_presencial"], {"1", "2", "3", "4"}, 0),
        (["concorrencia"], {"1", "2", "3", "4"}, 0),
        ([3], {"1", "2", "3", "4"}, 0),
    ],
)
async def test_compras_discovery_scopes_variants_using_the_published_pncp_code(
    modalities, retained, unclassified
):
    variants = (
        (4, "Concorrência - Presencial"),  # The published code takes precedence.
        (5, "Concorrência - Presencial"),
        (None, "Concorrência Eletrônica"),
        (None, "Concorrência"),
    )
    requests = []

    def handler(request):
        requests.append(request)
        rows = [
            {
                "idCompra": str(number),
                "numeroCompra": str(number),
                "codigoModalidade": 3,
                "modalidadeIdPncp": variant,
                "modalidadeNome": label,
            }
            for number, (variant, label) in enumerate(variants, 1)
        ]
        return httpx.Response(
            200, json={"resultado": rows, "totalPaginas": 1, "totalRegistros": len(rows)}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        connector = ComprasGovConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        result = await connector.discover_procurements(ProcurementFilters(modalities=modalities))
        assert len(requests) == 1 and requests[0].url.params["codigoModalidade"] == "3"
        assert {row.external_id for row in result.data} == retained
        assert result.unclassified_modality_rows == unclassified
        assert result.is_complete is not bool(unclassified)


@pytest.mark.parametrize("published_code", [None, 999])
async def test_compras_unknown_variant_cannot_certify_an_empty_page(published_code):
    def handler(_request):
        return httpx.Response(
            200,
            json={
                "resultado": [
                    {
                        "idCompra": "1",
                        "codigoModalidade": 3,
                        "modalidadeIdPncp": published_code,
                        "modalidadeNome": "Concorrência",
                    }
                ],
                "totalPaginas": 1,
                "totalRegistros": 1,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        connector = ComprasGovConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=client)
        )
        result = await connector.discover_procurements(
            ProcurementFilters(modalities=["concorrencia_eletronica"])
        )
    assert result.data == []
    assert result.availability is DataAvailability.TEMPORARY_ERROR
    assert result.partial and not result.is_complete
    assert result.unclassified_modality_rows == 1


@pytest.mark.asyncio
async def test_compras_arp_discovery_and_items_map_official_fields() -> None:
    requests: list[httpx.Request] = []
    registry_row = {
        "numeroControlePncpAta": "12345678000199-1-000001/2026",
        "numeroControlePncpCompra": "12345678000199-1-000002/2026",
        "numeroAtaRegistroPreco": "0001",
        "anoCompra": "2026",
        "codigoUnidadeGerenciadora": "980921",
        "nomeOrgao": "Órgão de Exemplo",
        "objeto": "Registro de preços de cadeiras",
        "statusAta": "Vigente",
        "dataAssinatura": "2026-01-01",
        "dataVigenciaInicial": "2026-01-01",
        "dataVigenciaFinal": "2026-12-31",
        "valorTotal": 100000.5,
        "ataExcluido": False,
        "linkAtaPNCP": "https://pncp.gov.br/app/atas/12345678000199/2026/1",
    }
    item_row = {
        "numeroItem": "1",
        "descricaoItem": "Cadeira escolar",
        "quantidadeHomologadaItem": 100,
        "valorUnitario": 150.25,
        "valorTotal": 15025.0,
        "maximoAdesao": 200,
        "niFornecedor": "12345678000199",
        "nomeRazaoSocialFornecedor": "Empresa Registrada Ltda.",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if "2.1_consultarARPItem_Id" in str(request.url):
            return httpx.Response(
                200, json={"resultado": [item_row], "totalPaginas": 1}, request=request
            )
        return httpx.Response(
            200,
            json={"resultado": [registry_row], "totalPaginas": 1, "totalRegistros": 1},
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.discover_price_registries(
        ProcurementFilters(
            start_date=date(2026, 1, 1), end_date=date(2026, 1, 31), unit_code="980921"
        )
    )

    assert result.availability is DataAvailability.AVAILABLE
    registry = result.data[0]
    assert registry.external_id == "12345678000199-1-000001/2026"
    assert registry.registry_number == "0001"
    assert registry.year == 2026
    assert registry.uasg == "980921"
    assert registry.total_value is not None
    assert registry.source_url == "https://pncp.gov.br/app/atas/12345678000199/2026/1"
    assert registry.source_record_ref == result.raw_records[0].record_key
    assert requests[0].url.params["dataVigenciaInicialMin"] == "2026-01-01"
    assert requests[0].url.params["codigoUnidadeGerenciadora"] == "980921"

    items = await connector.fetch_price_registry_items(registry.external_id)
    assert items.availability is DataAvailability.AVAILABLE
    item = items.data[0]
    assert item.item_number == "1"
    assert item.quantity is not None and item.unit_value is not None
    assert item.supplier_cnpj == "12345678000199"
    assert item.supplier_name == "Empresa Registrada Ltda."
    assert requests[-1].url.params["numeroControlePncpAta"] == "12345678000199-1-000001/2026"
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_compras_arp_negative_item_values_are_treated_as_unavailable() -> None:
    item_row = {
        "numeroItem": "1",
        "descricaoItem": "Item com valores inválidos",
        "quantidadeHomologadaItem": -1,
        "valorUnitario": -0.0001,
        "valorTotal": -0.0001,
        "maximoAdesao": -2,
        "niFornecedor": "12345678000195",
        "nomeRazaoSocialFornecedor": "Empresa Registrada Ltda.",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"resultado": [item_row], "totalPaginas": 1}, request=request
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.fetch_price_registry_items("12345678000195-1-000001/2026")

    assert result.availability is DataAvailability.AVAILABLE
    item = result.data[0]
    assert item.quantity is None
    assert item.unit_value is None
    assert item.total_value is None
    assert item.max_adhesion_quantity is None
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_compras_participants_exclude_people_and_cancelled_results() -> None:
    rows = [
        {
            "idCompraItem": "item-1",
            "numeroItemPncp": 1,
            "sequencialResultado": 1,
            "niFornecedor": "ABC123450001ZZ",
            "tipoPessoa": "PJ",
            "nomeRazaoSocialFornecedor": "Empresa válida Ltda.",
            "valorTotalHomologado": 100,
            "situacaoCompraItemResultadoNome": "Informado",
        },
        {
            "idCompraItem": "item-2",
            "numeroItemPncp": 2,
            "sequencialResultado": 1,
            "niFornecedor": "12345678901",
            "tipoPessoa": "PF",
            "nomeRazaoSocialFornecedor": "Pessoa física",
            "situacaoCompraItemResultadoNome": "Informado",
        },
        {
            "idCompraItem": "item-3",
            "numeroItemPncp": 3,
            "sequencialResultado": 1,
            "niFornecedor": "99999999000199",
            "tipoPessoa": "PJ",
            "nomeRazaoSocialFornecedor": "Resultado cancelado Ltda.",
            "situacaoCompraItemResultadoNome": "Cancelado",
            "dataCancelamentoPncp": "2026-09-16T09:00:00",
        },
        {
            "idCompraItem": "item-4",
            "numeroItemPncp": 4,
            "sequencialResultado": 1,
            "niFornecedor": "04252011000110",
            "tipoPessoa": "PJ",
            "nomeRazaoSocialFornecedor": "Proponente Ltda.",
            "situacaoCompraItemResultadoNome": "Não homologado",
        },
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["tipo"] == "idCompra"
        return httpx.Response(
            200,
            json={
                "resultado": rows,
                "totalRegistros": len(rows),
                "totalPaginas": 1,
                "paginasRestantes": 0,
            },
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.fetch_participants("98092105900012026")

    assert result.availability is DataAvailability.AVAILABLE
    assert result.is_complete
    assert result.raw_records[0].raw_payload["resultado"] == rows
    assert [participant.company_name for participant in result.data] == ["Empresa válida Ltda."]
    assert result.data[0].participation_role == "awarded"
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_compras_documents_are_explicitly_not_supported_without_http_call() -> None:
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(500, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    result = await connector.fetch_documents("id")

    assert result.availability is DataAvailability.NOT_SUPPORTED
    assert not called
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_compras_arp_details_use_published_number_and_uasg() -> None:
    from app.connectors.base import RawPriceRegistry

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/3_consultarUnidadesItem"):
            row = {
                "numeroItem": "1",
                "codigoPdm": "12345",
                "descricaoItem": "Cadeira",
                "fornecedor": "Empresa",
                "quantidadeRegistrada": 10,
                "saldoAdesoes": 4,
                "qtdLimiteAdesao": 20,
                "aceitaAdesao": True,
                "codigoUnidade": "980921",
                "nomeUnidade": "Unidade",
                "tipoUnidade": "gerenciadora",
            }
        elif path.endswith("/4_consultarEmpenhosSaldoItem"):
            row = {
                "numeroItem": "1",
                "unidade": "980921",
                "tipo": "empenho",
                "quantidadeRegistrada": 10,
                "quantidadeEmpenhada": 6,
                "saldoEmpenho": 4,
            }
        else:
            row = {
                "numeroItem": "1",
                "unidadeNaoParticipante": "12345678000199",
                "dataAprovacaoAnalise": "2026-09-01",
                "quantidadeAprovadaAdesao": 3,
            }
        return httpx.Response(
            200,
            json={"resultado": [row], "totalRegistros": 1, "totalPaginas": 1},
            request=request,
        )

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    registry = RawPriceRegistry(
        source="compras_gov",
        external_id="ata-1",
        registry_number="1",
        uasg="980921",
    )

    units = await connector.fetch_price_registry_units(registry)
    commitments = await connector.fetch_price_registry_commitments(registry)
    adhesions = await connector.fetch_price_registry_adhesions(registry)

    assert units.availability is DataAvailability.AVAILABLE
    assert units.data[0].adhesion_balance == 4
    assert units.data[0].accepts_adhesion is True
    assert commitments.data[0].balance == 4
    assert adhesions.data[0].requesting_unit == "12345678000199"
    await raw_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("persistent", [False, True])
async def test_contract_400_retries_smaller_first_page_once_with_same_scope(persistent):
    requests = []

    def handler(request):
        requests.append(dict(request.url.params))
        if persistent or len(requests) == 1:
            return httpx.Response(400)
        return httpx.Response(
            200,
            json={"resultado": [], "totalRegistros": 0, "totalPaginas": 0, "paginasRestantes": 0},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
        source = ComprasGovConnector(
            _settings(), http_client=AsyncHTTPClient(_settings(), client=raw)
        )
        result = await source.discover_contracts(
            ProcurementFilters(
                start_date=date(2026, 11, 18),
                end_date=date(2026, 12, 17),
                agency_cnpj="05303144000130",
                page_size=50,
            )
        )
    assert requests == [requests[0], {**requests[0], "tamanhoPagina": "10"}]
    assert requests[0]["codigoOrgao"] == "05303144000130"
    if persistent:
        assert result.http_error_status == 400 and not result.is_complete
    else:
        assert result.availability is DataAvailability.EMPTY


@pytest.mark.asyncio
async def test_compras_contracts_and_items_are_mapped() -> None:

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("2.1_consultarContratosItem_Id"):
            payload = {
                "resultado": [
                    {
                        "numeroItem": "1",
                        "descricaoIitem": "Cadeira",
                        "quantidadeItem": 10,
                        "valorUnitarioItem": 100,
                        "valorTotalItem": 1000,
                        "niFornecedor": "00000000000191",
                        "nomeRazaoSocialFornecedor": "Empresa",
                    }
                ],
                "totalPaginas": 1,
            }
        else:
            payload = {
                "resultado": [
                    {
                        "codigoOrgao": "12345678000199",
                        "numeroContrato": "0001",
                        "numeroControlePncpContrato": "contract-control-1",
                        "numeroControlePncpCompra": "compra-control-1",
                        "processo": "90001/2026",
                        "nomeOrgao": "Orgao",
                        "objeto": "Cadeiras",
                        "dataVigenciaInicial": "2026-09-01",
                        "dataVigenciaFinal": "2027-09-01",
                        "valorGlobal": 1000,
                        "valorAcumulado": 1000,
                        "niFornecedor": "00000000000191",
                        "nomeRazaoSocialFornecedor": "Empresa",
                    }
                ],
                "totalPaginas": 1,
            }
        return httpx.Response(200, json=payload, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
        _settings(), http_client=AsyncHTTPClient(_settings(), client=raw_client)
    )
    contracts = await connector.discover_contracts(
        ProcurementFilters(
            start_date=date(2026, 9, 1),
            end_date=date(2026, 9, 30),
            agency_cnpj="12345678000199",
        )
    )
    contract = contracts.data[0]
    items = await connector.fetch_contract_items(contract)

    assert contracts.availability is DataAvailability.AVAILABLE
    assert contract.contract_number == "0001"
    assert contract.pncp_control_number == "contract-control-1"
    assert contract.source_record_ref == contracts.raw_records[0].record_key
    assert items.data[0].description == "Cadeira"
    assert items.data[0].total_value == 1000
    await raw_client.aclose()


@pytest.mark.asyncio
async def test_compras_unexpected_json_is_not_empty() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"error": "maintenance"}, request=request)

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    connector = ComprasGovConnector(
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
