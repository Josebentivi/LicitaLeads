"""Municipal holiday identity from the purchasing unit's published IBGE code."""

import re
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Procurement
from app.services.procurement_sources import retained_procurement_values, source_identifier


async def municipality_ibge(db: AsyncSession, procurement: Procurement) -> str | None:
    """Never resolve a city by name alone or borrow a code from a neighboring row."""

    def published_code(row: dict[str, Any]) -> str | None:
        unit = row.get("unidadeOrgao")
        if isinstance(unit, dict):
            code = unit.get("codigoIbge")
            uf = unit.get("ufSigla")
            city = unit.get("municipioNome")
            uasg = unit.get("codigoUnidade")
        else:
            code = row.get("unidadeOrgaoCodigoIbge")
            uf = row.get("unidadeOrgaoUfSigla")
            city = row.get("unidadeOrgaoMunicipioNome")
            uasg = row.get("unidadeOrgaoCodigoUnidade")
        for published, current in (
            (uf, procurement.uf),
            (city, procurement.municipality),
            (uasg, procurement.uasg),
        ):
            if current and published and source_identifier(published) != source_identifier(current):
                return None
        value = source_identifier(code)
        return value if re.fullmatch(r"[1-9][0-9]{6}", value) else None

    candidates = await retained_procurement_values(db, procurement, published_code)
    codes = {value for value, _ in candidates}
    return next(iter(codes)) if len(codes) == 1 else None
