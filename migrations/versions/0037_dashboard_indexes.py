"""Count pending documents and recent procurements without reading text payloads."""

from alembic import op

revision = "0037_dashboard_indexes"
down_revision = "0036_collection_read_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Fresh databases may already have the indexes from the model metadata.
    op.create_index(
        "ix_documents_active_status",
        "documents",
        ["is_active", "extraction_status"],
        if_not_exists=True,
    )
    op.create_index(
        "ix_procurements_created_at", "procurements", ["created_at"], if_not_exists=True
    )


def downgrade() -> None:
    op.drop_index("ix_procurements_created_at", table_name="procurements")
    op.drop_index("ix_documents_active_status", table_name="documents")
