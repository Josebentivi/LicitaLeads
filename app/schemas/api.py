"""HTTP request and response schemas."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.json_schema import SkipJsonSchema


class ApiModel(BaseModel):
    """Base schema with ORM attribute support."""

    model_config = ConfigDict(from_attributes=True, use_enum_values=True)


class Page[T](ApiModel):
    """Stable page envelope for list endpoints."""

    items: list[T]
    page: int = 1
    page_size: int = 50
    total: int


class CrawlRunRequest(ApiModel):
    """Parameters for a manually-triggered crawl."""

    connector: Literal["pncp", "compras_gov", "all"] = "all"
    mode: Literal["procurements", "price_registries", "contracts"] = "procurements"
    uf: str = Field(default="MA", min_length=2, max_length=2)
    days: int | None = Field(default=7, ge=1, le=365)
    start_date: date | None = None
    end_date: date | None = None
    modalities: list[str] = Field(default_factory=lambda: ["pregao_eletronico"])
    municipality: str | None = None
    agency: str | None = None
    agency_cnpj: str | None = None
    unit_code: str | None = Field(default=None, min_length=1, max_length=30)
    keyword: str | None = None
    object_query: str | None = Field(default=None, max_length=200)
    object_preset: list[str] = Field(default_factory=list, max_length=30)
    object_group: str | None = None
    government_sphere: Literal["F", "E", "M", "D"] | None = None
    document_batch_size: int | None = Field(default=None, ge=1, le=500)
    discovery_kind: Literal["publication", "update", "open_proposals"] = "publication"
    force_refresh: bool = False

    @model_validator(mode="after")
    def validate_dates(self) -> CrawlRunRequest:
        """Require a coherent date range when explicit dates are supplied."""
        self.uf = self.uf.upper()
        if bool(self.start_date) != bool(self.end_date):
            raise ValueError("start_date and end_date must be supplied together")
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("start_date must not be later than end_date")
        return self


class CrawlRunResponse(ApiModel):
    """Acknowledgement for an asynchronous crawl."""

    id: UUID
    status: str
    connector: str
    started_at: datetime


class PaymentCrawlRequest(ApiModel):
    """One federal payment query by supplier and year."""

    company_cnpj: str
    year: int = Field(ge=2000, le=2100)
    phase: str | None = None


class MunicipalPaymentRunRequest(ApiModel):
    """One municipal payment source query by year."""

    source: str = Field(min_length=2, max_length=50, pattern=r"^[a-z0-9_-]+$")
    year: int = Field(ge=2000, le=2100)
    include_details: bool = False
    company_cnpj: str | None = Field(default=None, max_length=20)

    @model_validator(mode="after")
    def normalize_source(self) -> MunicipalPaymentRunRequest:
        self.source = self.source.strip().lower().replace("-", "_")
        return self


class LeadReviewRequest(ApiModel):
    """Human review decision attached to a lead."""

    decision: Literal["approved", "rejected", "needs_changes"]
    notes: str | None = Field(default=None, max_length=4000)
    reviewer: str | None = Field(default=None, max_length=255)


class LeadPatch(ApiModel):
    """Whitelisted mutable lead fields."""

    lead_status: (
        Literal[
            "new",
            "below_threshold",
            "pending_review",
            "approved",
            "rejected",
            "needs_changes",
            "archived",
        ]
        | SkipJsonSchema[None]
    ) = None
    assigned_to: str | None = Field(default=None, max_length=255)
    reason_summary: str | None = Field(default=None, max_length=4000)
    recommended_action: str | None = Field(default=None, max_length=4000)

    @field_validator("lead_status")
    @classmethod
    def _require_status_when_present(cls, value: str | None) -> str:
        if value is None:
            raise ValueError("O estado do lead não pode ser nulo.")
        return value


class OutreachRequest(ApiModel):
    """Request for an idempotent outreach draft."""

    channel: Literal["email", "whatsapp", "phone"] = "email"
    force_regenerate: bool = False


class EventCompanyLink(ApiModel):
    """Human-confirmed attribution of an event to an existing participant."""

    company_id: UUID
    reviewer: str | None = Field(default=None, max_length=255)
    note: str | None = Field(default=None, max_length=500)


class ContactImportError(ApiModel):
    """One rejected CSV row."""

    row: int
    message: str


class ContactImportResult(ApiModel):
    """Summary of an atomic contact CSV import."""

    created: int = 0
    updated: int = 0
    skipped: int = 0
    errors: list[ContactImportError] = Field(default_factory=list)


class ClearDataRequest(ApiModel):
    """Explicit confirmation for the destructive maintenance endpoint."""

    confirm: bool = False


class ClearDataResponse(ApiModel):
    """Rows and files removed by the maintenance reset."""

    counts: dict[str, int] = Field(default_factory=dict)
    files_removed: int = 0
    scheduler_paused: bool = False
    sqlite_compaction: Literal["completed", "pending", "unverified"] | None = None
    warning: str | None = None
