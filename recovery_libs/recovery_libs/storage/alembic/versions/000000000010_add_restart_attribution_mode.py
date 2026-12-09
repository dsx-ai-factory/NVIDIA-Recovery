# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Persist the effective attribution policy for each restart recommendation."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "000000000010"
down_revision: str | None = "000000000009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add the nullable policy while preserving legacy blocking Advice."""
    op.add_column("advice", sa.Column("attribution_mode", sa.String(length=16)))


def downgrade() -> None:
    """Remove the policy after non-blocking Advice has drained."""
    op.drop_column("advice", "attribution_mode")
