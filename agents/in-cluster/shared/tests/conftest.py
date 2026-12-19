from unittest.mock import MagicMock

import pytest

from agent_shared.actions import ActionExecutor
from agent_shared.guardrails import Guardrails
from shared_contracts.guardrails import CooldownTracker


class ListSink:
    def __init__(self):
        self.events = []

    def publish(self, event):
        self.events.append(event)


@pytest.fixture
def clock():
    """Mutable fake clock: clock[0] is 'now' in epoch seconds."""
    return [1_800_000_000.0]


@pytest.fixture
def tracker(clock):
    return CooldownTracker(clock=lambda: clock[0])


@pytest.fixture
def k8s():
    m = MagicMock(name="K8sClient")
    m.find_hpa_for_deployment.return_value = None
    m.list_nodes.return_value = []
    return m


@pytest.fixture
def sink():
    return ListSink()


@pytest.fixture
def executor(k8s, tracker, sink, monkeypatch):
    monkeypatch.delenv("AGENT_COOLDOWN_SCALE", raising=False)
    return ActionExecutor("test-agent", k8s=k8s, guardrails=Guardrails(tracker=tracker), sink=sink, dry_run=False)
