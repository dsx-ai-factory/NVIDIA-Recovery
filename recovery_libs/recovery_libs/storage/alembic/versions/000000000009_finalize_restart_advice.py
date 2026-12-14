# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Store optional restart finalization and its generation boundary."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "000000000009"
down_revision: str | None = "000000000008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add nullable columns so legacy Advice continues to release normally."""
    op.add_column("advice", sa.Column("finalized", sa.Boolean()))
    op.add_column("advice", sa.Column("restart_provisional_generation", sa.Integer()))


def downgrade() -> None:
    """Remove restart finalization fields after staged Advice has drained."""
    op.drop_column("advice", "restart_provisional_generation")
    op.drop_column("advice", "finalized")
