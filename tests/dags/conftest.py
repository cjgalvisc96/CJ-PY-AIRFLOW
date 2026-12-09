from collections import defaultdict
from types import SimpleNamespace

import pytest


class OutletEvents(defaultdict):
    """Dict-like stand-in for Airflow's ``outlet_events`` accessor."""

    def __init__(self):
        super().__init__(lambda: SimpleNamespace(extra=None))


@pytest.fixture
def outlet_events():
    return OutletEvents()


def asset_event(**extra):
    return SimpleNamespace(extra=extra)
