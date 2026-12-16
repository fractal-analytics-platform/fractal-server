"""Add slurm_rest resource type

Revision ID: 947db53046fd
Revises: 59b6587244c9
Create Date: 2026-11-10 16:47:06.362354

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "947db53046fd"
down_revision = "59b6587244c9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Manually update check constraint (not detected by autogenerate)
    with op.batch_alter_table("resource", schema=None) as batch_op:
        batch_op.drop_constraint(
            op.f("ck_resource_correct_type"), type_="check"
        )
        batch_op.create_check_constraint(
            op.f("ck_resource_correct_type"),
            "type IN ('local', 'slurm_sudo', 'slurm_ssh', 'slurm_rest')",
        )


def downgrade() -> None:
    # Manually update check constraint (not detected by autogenerate)
    with op.batch_alter_table("resource", schema=None) as batch_op:
        batch_op.drop_constraint(
            op.f("ck_resource_correct_type"), type_="check"
        )
        batch_op.create_check_constraint(
            op.f("ck_resource_correct_type"),
            "type IN ('local', 'slurm_sudo', 'slurm_ssh')",
        )
