# SPDX-License-Identifier: LicenseRef-MITNC-1.0

import pytest

from .operations import Ops


@pytest.fixture(params=["coroutine", "awaitable", "future"])
def ops(request: pytest.FixtureRequest) -> Ops:
    """Run each operation contract against all three supported awaitables."""
    return Ops(request.param)
