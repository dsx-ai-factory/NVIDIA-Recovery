# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Index raw scheduler IDs for checkpoint association."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "000000000008"
down_revision: str | None = "000000000007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add a nullable scheduler alias and its lookup index."""
    op.add_column("job_execution_records", sa.Column("canonical_job_id", sa.String(64)))
    op.create_index("canonical_job_id_index", "job_execution_records", ["canonical_job_id", "job_id"])


def downgrade() -> None:
    """Remove the internal scheduler alias and its index."""
    op.drop_index("canonical_job_id_index", table_name="job_execution_records")
    op.drop_column("job_execution_records", "canonical_job_id")
