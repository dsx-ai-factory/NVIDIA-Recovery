# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from recovery_libs.schema.job_manager.models import NodeAnalysisResponse, NodeAnalysisResult


@pytest.mark.regression
def test_node_analysis_response_keeps_its_fields_through_its_own_json():
    """A client parsing Job Manager's node analysis response must see the racks and jobs Job Manager returned."""
    response = NodeAnalysisResponse(
        expression="1/0 & 2/0",
        result=NodeAnalysisResult(nodes=["node-a"], count=1),
        grouped_by_rack={"rack-1": ["node-a"]},
        jobs_queried=["1/0", "2/0"],
    )
    parsed = NodeAnalysisResponse.model_validate(response.model_dump(mode="json", by_alias=True))
    assert parsed == response
