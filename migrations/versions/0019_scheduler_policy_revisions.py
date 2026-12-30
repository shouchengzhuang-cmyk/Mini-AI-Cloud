"""Keep project scheduler changes independent of audit log retention.

Revision ID: 0019_scheduler_policy_revisions
Revises: 0018_k8s_batch_node_placement
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0019_scheduler_policy_revisions"
down_revision: str | Sequence[str] | None = "0018_k8s_batch_node_placement"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "scheduler_policy_revisions",
        sa.Column(
            "project_id",
            sa.Uuid(),
            sa.ForeignKey("projects.id", ondelete="RESTRICT"),
            primary_key=True,
        ),
        sa.Column("version", sa.Integer(), primary_key=True),
        sa.Column("request_id", sa.Uuid(), nullable=False),
        sa.Column(
            "actor_user_id",
            sa.Uuid(),
            sa.ForeignKey("users.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("policy", sa.String(16), nullable=False),
        sa.Column("previous_policy", sa.String(16), nullable=False),
        sa.Column("operation", sa.String(16), nullable=False),
        sa.Column("experiment_id", sa.String(64), nullable=False),
        sa.Column("snapshot_digest", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("project_id", "request_id", name="uq_scheduler_policy_request"),
        sa.CheckConstraint("version > 0", name="positive_version"),
        sa.CheckConstraint("policy IN ('binpack','spread')", name="allowed_policy"),
        sa.CheckConstraint("previous_policy IN ('binpack','spread')", name="allowed_previous"),
        sa.CheckConstraint("policy <> previous_policy", name="policy_changed"),
        sa.CheckConstraint("operation IN ('apply','rollback')", name="allowed_operation"),
        sa.CheckConstraint("length(snapshot_digest) = 64", name="digest_length"),
    )


def downgrade() -> None:
    op.drop_table("scheduler_policy_revisions")
