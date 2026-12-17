"""Speed up the change history and latest successful collection queries."""

from alembic import op

revision = "0036_collection_read_indexes"
down_revision = "0035_federal_legacy_lookup"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Fresh installations may already have these indexes from model metadata.
    op.create_index(
        "ix_field_changes_decision_recorded",
        "field_changes",
        ["decision", "recorded_at"],
        if_not_exists=True,
    )
    op.create_index(
        "ix_source_records_latest",
        "source_records",
        ["collected_at", "http_status", "availability"],
        if_not_exists=True,
    )


def downgrade() -> None:
    op.drop_index("ix_source_records_latest", table_name="source_records")
    op.drop_index("ix_field_changes_decision_recorded", table_name="field_changes")
