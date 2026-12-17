"""Conservative assertion checks shared by rules, AI and stored-data repair."""

from __future__ import annotations

import re
import unicodedata

from .types import ParticipationRole

_AWARD = r"(?:vencedor(?:a)?|adjudicad[ao]|homologad[ao])"
_UNCONFIRMED_AWARD = re.compile(
    r"\b(?:nao|nunca|jamais|sem|caso|se for|seja|fosse|seria|sera|poder(?:a|ia)|devera|"
    r"alega|alegou|sustenta|sustentou|requer|requereu|solicita|solicitou|pede|pediu|"
    r"contra|em face d[aeo]|impugnou|questionou|contestou|"
    r"outr[ao]|concorrente|rival|terceir[ao]|recorrid[ao])\b"
    r"[^;]{0,140}\b" + _AWARD + r"\b"
)
_DIRECT_ROLE = re.compile(
    r"^[\s,|:()–—-]*(?:(?:licitante|participante|fornecedor[a]?)\s*)?"
    r"(?:(?:d[eo]|n[oa])\s+(?:item|lote)\s+[\d.-]+[a-z]?[\s,|:–—-]*)?"
    r"(?:(?:foi|restou|fica|e)\s+(?:[ao]\s+)?)?(?:(?:declarad[ao]|sagrou-se)\s+)?"
    r"(?P<role>vencedor(?:a)?|adjudicad[ao])\b"
)
_ROLE_LABEL = re.compile(
    r"\b(?P<role>vencedor(?:a)?|adjudicad[ao])"
    r"(?:\s*[:|–—-]\s*|\s+(?:em favor d[ao]|a|ao)\s+(?:empresa|licitante|fornecedor[a]?)\s+)"
    r"[^:;|]{1,160}$"
)


def fold(text: str) -> str:
    return "".join(
        c for c in unicodedata.normalize("NFKD", text.casefold()) if not unicodedata.combining(c)
    )


def assertion_diagnostic(text: str, title: str | None = None) -> str | None:
    """Return why a passage cannot establish a performed procurement act.

    Contextual patterns deliberately avoid banning isolated words such as
    'minuta', which may occur in a genuine decision about that document.
    """
    value = fold(text)
    heading = fold(title or "").replace("_", "-")
    if re.search(r"\bminuta[-\s]+(?:de[-\s]+)?(?:ata|contrato)", heading):
        return "template_document"
    if re.search(
        r"\b(?:constantes?|condicoes|conforme|nos termos).{0,100}\b(?:proposta adjudicada|licitacao homologada)\b",
        value,
    ):
        return "contractual_reference"
    if re.search(r"\b(?:em outro|no outro|de outro)\s+(?:processo|pregao|certame)\b", value):
        return "other_proceeding"
    statuses = sum(
        word in value
        for word in ("arrematante", "desclassificado", "inabilitado", "classificado", "rejeitado")
    )
    if (statuses >= 4 and (";" in value or "legenda" in value)) or re.search(
        r"\blegenda\s*[:\-]", value
    ):
        return "status_legend"
    if re.search(
        r"\b(?:sera|serao|podera|poderao|devera|deverao)\s+(?:ser\s+)?"
        r"(?:inabilitad|desclassificad|classificad|adjudicad|homologad|rejeitad|declarad[ao]s?\s+vencedor)",
        value,
    ):
        return "future_rule"
    if re.search(
        r"\b(?:caso|se)\s+(?:o |a )?(?:licitante|empresa|proposta).{0,90}\b(?:inabilitad|desclassificad|declarad[ao]\s+vencedor)",
        value,
    ) or re.search(
        r"\b(?:se\s+(?:for|vier\s+a\s+ser)|caso\s+(?:seja|venha\s+a\s+ser))\s+"
        r"(?:inabilitad|desclassificad|classificad|adjudicad|homologad|declarad[ao]s?\s+vencedor)",
        value,
    ):
        return "conditional_rule"
    if re.search(
        r"\b(?:alega|alegou|sustenta|sustentou|requer|requereu)\b.{0,100}\b(?:inabilitacao|desclassificacao|declarad[ao]\s+vencedor[ao]?)\b",
        value,
    ) and not re.search(r"\b(?:decido|decidiu|indefiro|defiro|decisao)\b", value):
        return "unconfirmed_allegation"
    return None


def nonaward_status(status: str | None) -> bool:
    """Recognize negative result labels. Cancellations have their own lifecycle."""
    normalized = re.sub(r"[^a-z0-9]+", " ", fold(status or "")).strip()
    return bool(
        re.fullmatch(
            r"nao (?:foi )?(?:homologad|adjudicad|informad)[ao]s?|sem vencedor(?:a)?"
            r"|(?:desert|fracassad)[ao]s?",
            normalized,
        )
    )


def nonaward_supplier(name: str | None) -> bool:
    return nonaward_status(name)


def explicit_nonaward(status: str | None) -> bool:
    """An unknown result ("não informado") cannot withdraw a prior award."""
    return nonaward_status(status) and "informad" not in fold(status or "")


def unconfirmed_award(text: str) -> bool:
    """Keep references to disputed, hypothetical or other parties' awards out of facts."""
    return bool(_UNCONFIRMED_AWARD.search(fold(text)))


def document_award_role(before_cnpj: str, after_cnpj: str) -> ParticipationRole | None:
    """Require a positive label or predicate attached to the sole bidder in this act."""
    if unconfirmed_award(before_cnpj + " " + after_cnpj):
        return None
    match = _DIRECT_ROLE.match(fold(after_cnpj)) or _ROLE_LABEL.search(fold(before_cnpj))
    if not match:
        return None
    if match["role"].startswith("vencedor"):
        return ParticipationRole.WINNER
    return ParticipationRole.AWARDED
