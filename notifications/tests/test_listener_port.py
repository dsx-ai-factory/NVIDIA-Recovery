# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

import pytest
from notifications.main import main


@pytest.mark.parametrize("port", [None, 18081])
def test_listener_port(config, mocker, port):
    """Keep the standalone default and honor the chart's HTTP port setting."""
    if port is not None:
        config.set("HTTP_PORT", port)
    run = mocker.patch("notifications.main.uvicorn.run")
    main()
    run.assert_called_once()
    assert run.call_args.kwargs["port"] == (8080 if port is None else port)


@pytest.mark.parametrize("port", [0, 65536, True, 1234.5, "invalid"])
def test_invalid_listener_port(config, mocker, port):
    """Reject invalid standalone settings before Uvicorn binds a socket."""
    config.set("HTTP_PORT", port)
    run = mocker.patch("notifications.main.uvicorn.run")
    with pytest.raises(ValueError, match="HTTP_PORT"):
        main()
    run.assert_not_called()
