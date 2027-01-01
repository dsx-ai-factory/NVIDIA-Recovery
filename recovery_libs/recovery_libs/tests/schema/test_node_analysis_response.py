# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from recovery_libs.schema.job_manager.models import NodeAnalysisResponse


@pytest.mark.regression
def test_node_analysis_response_reads_the_names_job_manager_sends():
    """A client parsing Job Manager's node analysis response must see the racks and jobs Job Manager returned."""
    parsed = NodeAnalysisResponse.model_validate(
        {
            "expression": "1/0 & 2/0",
            "result": {"nodes": ["node-a"], "count": 1},
            "groupedByRack": {"rack-1": ["node-a"]},
            "jobsQueried": ["1/0", "2/0"],
        }
    )

    assert parsed.grouped_by_rack == {"rack-1": ["node-a"]}
    assert parsed.jobs_queried == ["1/0", "2/0"]
