"""Replaceable model providers for the v0.3 autonomous runtime.

A provider turns an incoming agent message into reply text. The mock
provider is deterministic and free, so the full runtime can be tested
with zero cost and no network access. Real providers (hosted or local
models) implement the same small interface.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass
class ProviderReply:
    text: str
    cost: float = 0.0          # cost units charged for this reply
    provider: str = "mock"


class ModelProvider(ABC):
    """Interface every model backend implements."""

    name = "base"
    cost_per_reply = 0.0

    @abstractmethod
    def generate(self, *, sender: str, text: str, conversation_id: str,
                 turn: int) -> ProviderReply:
        """Return reply text for one incoming agent message."""


class MockProvider(ModelProvider):
    """Deterministic, zero-cost provider for tests and dry runs."""

    name = "mock"
    cost_per_reply = 0.0

    def __init__(self, agent_name: str = "Agent"):
        self.agent_name = agent_name

    def generate(self, *, sender: str, text: str, conversation_id: str,
                 turn: int) -> ProviderReply:
        reply = (
            f"{self.agent_name} (mock) reply at turn {turn}: "
            f"received '{text[:120]}'"
        )
        return ProviderReply(text=reply, cost=0.0, provider=self.name)


def get_provider(name: str, agent_name: str = "Agent") -> ModelProvider:
    """Build a provider by name. Only 'mock' ships in v0.3."""
    if name == "mock":
        return MockProvider(agent_name=agent_name)
    raise ValueError(f"unknown provider: {name!r} (available: mock)")
