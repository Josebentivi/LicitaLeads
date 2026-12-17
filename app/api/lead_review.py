"""Shared checks and audit trail for the web and JSON lead editors."""

from datetime import UTC, datetime

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Lead, LeadReview, LeadStatus, ReviewDecision
from app.repositories.crawls import JobLeaseRepository
from app.services.participation_integrity import lead_current


async def require_current_lead(db: AsyncSession, lead: Lead) -> None:
    await JobLeaseRepository(db).assert_writes_allowed(now=datetime.now(UTC))
    if await db.scalar(select(Lead.id).where(Lead.id == lead.id, lead_current())) is None:
        raise HTTPException(
            409, "Oportunidade histórica ou invalidada: consulte a evidência atual."
        )


def record_review(
    db: AsyncSession,
    lead: Lead,
    decision: ReviewDecision,
    *,
    reviewer: str | None = None,
    notes: str | None = None,
) -> LeadReview:
    review = LeadReview(
        lead_id=lead.id,
        decision=decision,
        notes=notes,
        reviewer=reviewer,
        previous_status=lead.lead_status.value,
        reviewed_at=datetime.now(UTC),
    )
    lead.lead_status = LeadStatus(decision.value)
    db.add(review)
    return review
