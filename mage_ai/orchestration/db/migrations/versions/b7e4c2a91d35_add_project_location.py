"""Add project_location: where each project lives, by its project_uuid

Triggers, secrets and jobs are kept under the project's path. A project restored or moved
to another path saw none of them: its triggers.yaml was made again under new ids and its
schedules ran their last times again (L-285). The server records the path of each
project_uuid at start and re-points the rows when the project moved
(project_location.py).

Revision ID: b7e4c2a91d35
Revises: 6cfa697ff217
Create Date: 2026-12-20

"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import mysql

revision = 'b7e4c2a91d35'
down_revision = '6cfa697ff217'
branch_labels = None
depends_on = None


def _time():
    # Microseconds on MySQL and MariaDB, as every MageML time (41bd447afeb3).
    return sa.DateTime(timezone=True).with_variant(
        mysql.DATETIME(fsp=6, timezone=True), 'mysql', 'mariadb',
    )


def upgrade() -> None:
    op.create_table(
        'project_location',
        sa.Column('id', sa.Integer(), nullable=False),
        sa.Column('created_at', _time(), server_default=sa.func.now(), nullable=True),
        sa.Column('updated_at', _time(), server_default=sa.func.now(), nullable=True),
        sa.Column('project_uuid', sa.String(length=255), nullable=False),
        sa.Column('repo_path', sa.Text(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('project_uuid', name='uq_project_location_project_uuid'),
    )


def downgrade() -> None:
    op.drop_table('project_location')
