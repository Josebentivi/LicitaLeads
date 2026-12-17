"""Offline cross-checks for official identities, page boundaries and diagnostics."""

from contextlib import asynccontextmanager
from types import SimpleNamespace

import httpx
import pytest

from app.connectors.base import DataAvailability, ProcurementFilters, RawContract
from app.connectors.compras_gov import ComprasGovConnector
from app.connectors.http import AsyncHTTPClient
from app.connectors.pncp import PNCPConnector
from app.services.documents.pncp_urls import PNCPDocumentConflict, resolve_pncp_document
from app.services.ingestion.documents import SecureDocumentDownloader

ID = "98092105900012026"
OTHER_ID = "98092105900022026"
CONTROL = "00000000000191-1-000003/2026"
OTHER_CONTROL = "00000000000191-1-000103/2026"
CATALOG = "https://pncp.gov.br/api/pncp/v1/orgaos/00000000000191/compras/2026/3/arquivos"


@asynccontextmanager
async def mocked(adapter, payload):
    def respond(request):
        value = payload(request) if callable(payload) else payload
        return httpx.Response(value) if isinstance(value, int) else httpx.Response(200, json=value)

    settings = SimpleNamespace(http_max_retries=0, http_min_request_interval_seconds=0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        yield adapter(settings, http_client=AsyncHTTPClient(settings, client=client))


@pytest.mark.parametrize(
    "requested,rows",
    [
        (ID, [{"idCompra": OTHER_ID}]),
        (ID, [{"idCompra": ID}, {"idCompra": OTHER_ID}]),
        (CONTROL, [{"numeroControlePNCP": OTHER_CONTROL}]),
    ],
)
async def test_compras_refuses_ambiguous_or_different_detail(requested, rows):
    payload = {"resultado": rows}
    async with mocked(ComprasGovConnector, payload) as connector:
        result = await connector.fetch_procurement(requested)
    assert result.data is None and result.partial
    assert result.detail_conflict == "identity"
    assert result.raw_records[0].raw_payload == payload


@pytest.mark.parametrize("method", ["fetch_items", "fetch_results"])
async def test_compras_rejects_only_children_with_conflicting_purchase_keys(method):
    valid = {"idCompra": ID, "numeroItemPncp": 1, "niFornecedor": "04252011000110"}
    rows = [
        valid,
        {**valid, "numeroItemPncp": 2, "idCompra": OTHER_ID},
        {**valid, "numeroItemPncp": 3, "numeroControlePNCP": OTHER_CONTROL},
    ]

    def payload(request):
        if "/1.1_" in request.url.path:
            return {"resultado": [{"idCompra": ID, "numeroControlePNCP": CONTROL}]}
        return {"resultado": rows}

    async with mocked(ComprasGovConnector, payload) as connector:
        assert (await connector.fetch_procurement(ID)).is_complete
        result = await getattr(connector, method)(ID)
    assert [item.item_number for item in result.data] == ["1"]
    assert result.partial and not result.is_complete
    assert result.raw_records[0].raw_payload["resultado"] == rows


@pytest.mark.parametrize("method", ["fetch_items", "fetch_results"])
async def test_compras_also_checks_purchase_id_when_queried_by_control(method):
    valid = {"numeroItemPncp": 1, "niFornecedor": "04252011000110"}
    rows = [valid, {**valid, "idCompra": OTHER_ID, "numeroItemPncp": 2}]

    def payload(request):
        if "/1.1_" in request.url.path:
            return {"resultado": [{"idCompra": ID, "numeroControlePncpCompra": CONTROL}]}
        return {"resultado": rows}

    async with mocked(ComprasGovConnector, payload) as connector:
        header = await connector.fetch_procurement(CONTROL)
        assert header.data.pncp_control_number == CONTROL
        result = await getattr(connector, method)(CONTROL)
    assert [item.item_number for item in result.data] == ["1"]
    assert result.partial and not result.is_complete


async def test_compras_repeated_item_without_pncp_number_is_incomplete():
    row = {"idCompra": ID, "numeroItem": 1}
    async with mocked(ComprasGovConnector, {"resultado": [row, row]}) as connector:
        result = await connector.fetch_items(ID)
    assert result.partial and not result.is_complete


async def test_pncp_contract_fallback_requires_normalized_fields():
    valid = {
        "orgaoEntidade": {"cnpj": "00000000000191"},
        "anoContrato": 2026,
        "sequencialContrato": 1,
    }
    rows = [
        valid,
        {**valid, "orgaoEntidade": {"cnpj": " "}},
        {**valid, "anoContrato": " "},
        {**valid, "sequencialContrato": "x"},
    ]
    async with mocked(PNCPConnector, {"data": rows}) as connector:
        result = await connector.discover_contracts(
            ProcurementFilters(agency_cnpj="00000000000191")
        )
    assert result.partial and not result.is_complete
    assert [row.external_id for row in result.data] == ["00000000000191:2026:1"]
    assert result.raw_records[0].raw_payload == {"data": rows}


@pytest.mark.parametrize(
    "url",
    [
        CATALOG.replace("00000000000191", "04252011000110") + "/1",
        CATALOG.replace("/2026/", "/2025/") + "/1",
        CATALOG.replace("/3/", "/103/") + "/1/",
        CATALOG + "/2",
    ],
)
async def test_pncp_conflicting_documents_never_become_downloads(url):
    rows = [{"sequencialDocumento": 1, "url": url}]
    async with mocked(PNCPConnector, rows) as connector:
        result = await connector.fetch_documents(CONTROL)
    assert result.partial and result.availability is DataAvailability.TEMPORARY_ERROR
    assert result.data == [] and result.raw_records[0].raw_payload == rows
    with pytest.raises(PNCPDocumentConflict):
        resolve_pncp_document(url, result.raw_records[0], strict=True)


async def test_download_normalizes_trailing_slash_only_with_matching_pncp_catalog():
    original = CATALOG + "/1/"
    rows = [{"sequencialDocumento": 1, "url": original}]
    async with mocked(PNCPConnector, rows) as connector:
        result = await connector.fetch_documents(CONTROL)
    assert result.is_complete and result.data[0].download_url == original
    resolution = resolve_pncp_document(original, result.raw_records[0], strict=True)
    assert resolution and resolution.original_url == original
    assert resolve_pncp_document(original, None) is None

    async def public(host, port):
        return ["93.184.216.34"]

    def download(request):
        assert str(request.url) == CATALOG + "/1"
        return httpx.Response(200, content=b"%PDF-1.4 file")

    async with httpx.AsyncClient(transport=httpx.MockTransport(download)) as client:
        downloader = SecureDocumentDownloader(
            allowed_hosts={"pncp.gov.br"}, client=client, resolver=public
        )
        assert (await downloader.download(original, resolution=resolution)).url == CATALOG + "/1"


@pytest.mark.parametrize("source", [PNCPConnector, ComprasGovConnector])
@pytest.mark.parametrize("problem", ["empty", "total", "pages", "repeated", "unexpected-number"])
async def test_unstable_detail_cannot_confirm_or_retract_facts(source, problem):
    pncp = source == PNCPConnector

    def pages(request):
        page = int(request.url.params["pagina"])
        if page == 2 and problem == "empty":
            return 204
        number = 1 if problem == "repeated" else page
        row = (
            {"sequencialDocumento": number, "url": f"{CATALOG}/{number}", "statusAtivo": False}
            if pncp
            else {"numeroItemPncp": number, "idCompra": ID}
        )
        return {
            "data" if pncp else "resultado": [row],
            "totalPaginas": 3 if page == 2 and problem == "pages" else 2,
            "totalRegistros": 3 if page == 1 and problem == "total" else 2,
            "numeroPagina": 1 if problem == "unexpected-number" else page,
        }

    async with mocked(source, pages) as connector:
        result = await (connector.fetch_documents(CONTROL) if pncp else connector.fetch_items(ID))
    assert len(result.data) == 1 and len(result.raw_records) == 2
    assert result.is_available and result.partial and not result.is_complete
    assert not result.pagination.truncated
    assert result.pagination.total_records == (3 if problem == "total" else 2)


@pytest.mark.parametrize(
    "payload",
    [
        {"documentos": []},
        {"data": [], "itens": [{"numeroItem": 1}]},
        {"data": [], "documentos": [{"url": CATALOG + "/1"}]},
    ],
)
async def test_unexpected_pncp_item_catalog_is_not_a_confirmed_empty_list(payload):
    async with mocked(PNCPConnector, payload) as connector:
        result = await connector.fetch_items(CONTROL)
    assert result.availability is DataAvailability.TEMPORARY_ERROR and result.partial
    assert result.raw_records[0].raw_payload == payload


@pytest.mark.parametrize("payload", [204, []])
async def test_compras_empty_contract_listing_keeps_the_evidence(payload):
    async with mocked(ComprasGovConnector, payload) as connector:
        result = await connector.discover_contracts(
            ProcurementFilters(agency_cnpj="00000000000191")
        )
    assert result.availability is DataAvailability.EMPTY and result.is_complete
    assert result.raw_records[0].http_status == (204 if payload == 204 else 200)
    assert result.pagination.total_records == 0


@pytest.mark.parametrize("operation", ["terms", "items", "results"])
@pytest.mark.parametrize("missing_page", [1, 2])
async def test_detail_http_failure_is_not_a_pagination_limit(operation, missing_page):
    pncp = operation == "terms"

    def pages(request):
        if pncp and not request.url.path.endswith("/termos"):
            return {"status": "active"}
        page = int(request.url.params["pagina"])
        if page == missing_page:
            return 404
        row = (
            {"sequencialTermoContrato": 1}
            if pncp
            else {"numeroItemPncp": 1, "niFornecedor": "04252011000110"}
        )
        return {"data" if pncp else "resultado": [row], "totalPaginas": 2, "totalRegistros": 2}

    async with mocked(PNCPConnector if pncp else ComprasGovConnector, pages) as connector:
        if pncp:
            contract = RawContract(
                source="pncp",
                external_id=CONTROL.replace("-1-", "-2-"),
                year=2026,
                agency_cnpj="00000000000191",
                sequence=3,
            )
            result = await connector.fetch_contract_terms(contract)
        else:
            result = await getattr(connector, "fetch_" + operation)(ID)
    assert result.partial and not result.is_complete and result.http_error_status == 404
    assert not result.pagination.truncated
    assert f"página {missing_page}" in result.diagnostic and "HTTP 404" in result.diagnostic
    assert len(result.data) == len(result.raw_records) == missing_page - 1


@pytest.mark.parametrize(
    "adapter,operation,base,unit,linked",
    [
        (
            PNCPConnector,
            "price_registries",
            {"cnpjOrgao": "00000000000191", "anoAta": 2026, "numeroAtaRegistroPreco": "7"},
            "codigoUnidadeOrgao",
            "numeroControlePNCPCompra",
        ),
        (
            ComprasGovConnector,
            "price_registries",
            {"anoCompra": 2026, "numeroAtaRegistroPreco": "7"},
            "codigoUnidadeGerenciadora",
            "numeroControlePncpCompra",
        ),
        (
            ComprasGovConnector,
            "contracts",
            {
                "codigoOrgao": "00000000000191",
                "numeroContrato": "7",
                "dataVigenciaInicial": "2026-01-01",
            },
            "codigoUnidadeGestora",
            "numeroControlePncpCompra",
        ),
    ],
)
async def test_fallback_requires_complete_distinct_keys_and_stays_local(
    adapter, operation, base, unit, linked
):
    rows = [
        {**base, unit: "111", linked: CONTROL},
        {**base, unit: "222", linked: CONTROL},
        {**base, unit: "111", linked: OTHER_CONTROL},
        {**base, linked: CONTROL},
        {**base, unit: "111"},
    ]
    calls = []

    def payload(request):
        calls.append(request.url.path)
        return {"data" if adapter == PNCPConnector else "resultado": rows}

    async with mocked(adapter, payload) as connector:
        filters = ProcurementFilters(agency_cnpj="00000000000191")
        result = await getattr(connector, "discover_" + operation)(filters)
        assert result.partial and len(result.data) == 3
        assert len({row.external_id for row in result.data}) == 3
        for row in result.data:
            assert row.pncp_control_number is None and "None" not in row.external_id
            if adapter == ComprasGovConnector:
                if operation == "contracts":
                    await connector.fetch_contract_items(row)
                    await connector.fetch_contract(row.external_id)
                else:
                    await connector.fetch_price_registry_items(row.external_id)
                    await connector.fetch_price_registry(row.external_id)
    assert len(calls) == 1
    assert result.raw_records[0].raw_payload == {
        "data" if adapter == PNCPConnector else "resultado": rows
    }
