"""Resolve PNCP's internal document URLs using the stored official listing only."""

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

_CATALOG = (
    r"/(?:api/pncp|pncp-api)/v1/orgaos/(?P<cnpj>[A-Z0-9]{14})"
    r"/compras/(?P<year>\d{4})/(?P<procurement>[0-9]+)/arquivos"
)
_LISTING = re.compile(_CATALOG + "/?", re.IGNORECASE)
_FILE = re.compile(_CATALOG + r"/(?P<document>[0-9]+)/?", re.IGNORECASE)


class PNCPDocumentConflict(ValueError):
    """A recognized PNCP file belongs to a different purchase or document."""


def _number(value: Any) -> str:
    text = str(value).strip()
    return (text.lstrip("0") or "0") if text.isdigit() else text


def check_document_identity(
    url: str, cnpj: str, year: int | str, purchase: int | str, sequence: Any = None
) -> None:
    """Check a published path even when a query string prevents canonical rewriting."""
    try:
        parsed = urlsplit(url)
        if parsed.hostname != "pncp.gov.br":
            return
    except ValueError:
        return
    match = _FILE.fullmatch(parsed.path)
    if match is None:
        return
    if (
        match["cnpj"].upper() != cnpj.upper()
        or _number(match["year"]) != _number(year)
        or _number(match["procurement"]) != _number(purchase)
        or (sequence not in (None, "") and _number(match["document"]) != _number(sequence))
    ):
        raise PNCPDocumentConflict("Arquivo do PNCP diverge da compra ou do sequencial publicado")


def _resource(url: str) -> tuple[str, str, str, str] | None:
    try:
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or parsed.hostname != "pncp.gov.br"
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
        ):
            return None
        # Validate malformed port syntax without ever connecting to that port.
        _ = parsed.port
    except ValueError:
        return None
    match = _FILE.fullmatch(parsed.path)
    if match is None:
        return None
    return (
        match["cnpj"].upper(),
        _number(match["year"]),
        _number(match["procurement"]),
        _number(match["document"]),
    )


@dataclass(frozen=True)
class PNCPDocumentResolution:
    original_url: str
    canonical_url: str
    resource: tuple[str, str, str, str]

    def resolve(self, url: str) -> str:
        identity = _resource(url)
        if identity is None:
            if urlsplit(url).hostname == "pncp.gov.br":
                raise ValueError("ambiguous PNCP document redirect")
            return url
        if identity != self.resource:
            raise ValueError("PNCP redirect changed the official document identity")
        return self.canonical_url


def resolve_pncp_document(
    url: str, record: Any, *, strict: bool = False
) -> PNCPDocumentResolution | None:
    if record is None or record.source != "pncp":
        return None
    try:
        endpoint = urlsplit(record.endpoint)
        endpoint_port = endpoint.port
    except ValueError:
        return None
    catalog = _LISTING.fullmatch(endpoint.path)
    if (
        endpoint.scheme != "https"
        or endpoint.hostname != "pncp.gov.br"
        or endpoint.username is not None
        or endpoint.password is not None
        or endpoint.fragment
        or endpoint_port not in {None, 443}
        or catalog is None
    ):
        return None
    payload = record.raw_payload
    rows = (
        payload
        if isinstance(payload, list)
        else next(
            (
                payload[key]
                for key in ("data", "documentos", "arquivos")
                if isinstance(payload, dict) and isinstance(payload.get(key), list)
            ),
            [],
        )
    )
    sequences = [
        row.get("sequencialDocumento")
        for row in rows
        if isinstance(row, dict) and str(row.get("url") or row.get("uri")) == url
    ]
    try:
        for sequence in sequences or [None]:
            check_document_identity(
                url, catalog["cnpj"], catalog["year"], catalog["procurement"], sequence
            )
    except PNCPDocumentConflict:
        if strict:
            raise
        return None
    identity = _resource(url)
    if identity is None or not any(_number(value) == identity[3] for value in sequences):
        return None
    cnpj, year, purchase, document = identity
    listing = f"/v1/orgaos/{cnpj}/compras/{year}/{purchase}/arquivos"
    canonical = f"https://pncp.gov.br/api/pncp{listing}/{document}"
    return PNCPDocumentResolution(url, canonical, identity)
