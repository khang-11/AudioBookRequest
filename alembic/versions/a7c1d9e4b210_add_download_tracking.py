"""add download tracking to audiobooks

Revision ID: a7c1d9e4b210
Revises: cafe562e2832
Create Date: 2026-11-29

Adds the columns needed to tell "the torrent was grabbed" apart from "the file
is in Audiobookshelf", and to follow a download's progress:

  download_hash         torrent info hash, so the download client can be polled
  download_state        queued | downloading | complete | error
  download_progress     0.0 - 1.0 as reported by the download client
  download_updated_at   last time the download client was consulted
  library_checked_at    last time Audiobookshelf was asked if the book is there
"""

import sqlalchemy as sa
from sqlmodel import UTCDateTime

from alembic import op

revision = "a7c1d9e4b210"
down_revision = "cafe562e2832"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("audiobook", sa.Column("download_hash", sa.String(), nullable=True))
    op.add_column("audiobook", sa.Column("download_state", sa.String(), nullable=True))
    op.add_column("audiobook", sa.Column("download_progress", sa.Float(), nullable=True))
    # SQLModel maps a plain `datetime` annotation to its own UTCDateTime, so the
    # migration must use the same type or `alembic check` sees a pending change
    # (Postgres only - SQLite compares loosely).
    op.add_column(
        "audiobook", sa.Column("download_updated_at", UTCDateTime(), nullable=True)
    )
    op.add_column(
        "audiobook", sa.Column("library_checked_at", UTCDateTime(), nullable=True)
    )
    op.create_index(
        "ix_audiobook_download_hash", "audiobook", ["download_hash"], unique=False
    )


def downgrade() -> None:
    op.drop_index("ix_audiobook_download_hash", table_name="audiobook")
    op.drop_column("audiobook", "library_checked_at")
    op.drop_column("audiobook", "download_updated_at")
    op.drop_column("audiobook", "download_progress")
    op.drop_column("audiobook", "download_state")
    op.drop_column("audiobook", "download_hash")
