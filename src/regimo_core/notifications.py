"""Notification registry — the kinds of statement collections EDO moves
(Phase 3, DMP first, extensible).

A **notification** (Context Map §4) is a transportable collection of domain
statements — a DMP today, others later (SMS observation packages, ORCID
works, …). The registry declares each notification kind once: which schema
its payloads conform to (``schema_id``) and which bus topic carries them.
It is the vocabulary the sockets, the bus and the UI share when they talk
about *what* is being moved — the pub/sub registry models *who talks to
whom*, this registry models *what is being said*.

Deliberately declarative and loud, like the pub/sub registry: a duplicate
kind or an unknown lookup is an error, not a silent default.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional


class NotificationError(ValueError):
    """Raised for invalid or conflicting notification registry operations."""


@dataclass(frozen=True)
class NotificationSpec:
    """One notification kind and where its payloads live on the bus."""

    notification_id: str          # e.g. "dmp"
    name: str
    schema_id: str                # e.g. "madmp-lightmodel"
    topic: str                    # e.g. "edo.dmp.v1"
    description: str = ""


class NotificationRegistry:
    """In-memory registry of notification kinds (DMP first, extensible)."""

    def __init__(self) -> None:
        self._specs: Dict[str, NotificationSpec] = {}

    # -- declarations ---------------------------------------------------------

    def register(self, spec: NotificationSpec) -> NotificationSpec:
        """Declare a notification kind; duplicate ids are a conflict."""
        notification_id = (spec.notification_id or "").strip()
        if not notification_id:
            raise NotificationError("notification_id must be a non-empty string")
        if notification_id in self._specs:
            raise NotificationError(
                f"notification kind already registered: {notification_id}")
        self._specs[notification_id] = spec
        return spec

    # -- lookup ---------------------------------------------------------------

    def kinds(self) -> List[NotificationSpec]:
        return list(self._specs.values())

    def kind(self, notification_id: str) -> NotificationSpec:
        """Look up one kind by id (loud on unknown ids)."""
        spec = self._specs.get((notification_id or "").strip())
        if spec is None:
            raise NotificationError(
                f"unknown notification kind: {notification_id} "
                f"(registered: {', '.join(sorted(self._specs)) or 'none'})")
        return spec

    # -- (de)serialisation ----------------------------------------------------

    def to_dict(self) -> Dict[str, dict]:
        return {k: dict(vars(s)) for k, s in self._specs.items()}

    @classmethod
    def from_dict(cls, data: Dict[str, dict]) -> "NotificationRegistry":
        registry = cls()
        for raw in data.values():
            registry.register(NotificationSpec(**raw))
        return registry


def notification_registry() -> NotificationRegistry:
    """The notification kinds declared by regimo-core (DMP first).

    Extensible: future statement collections (SMS observation packages,
    ORCID works, …) register here with their schema_id + topic — the
    registry stays the single vocabulary for "what is being moved".
    """
    registry = NotificationRegistry()
    registry.register(NotificationSpec(
        notification_id="dmp",
        name="Data Management Plan",
        schema_id="madmp-lightmodel",
        topic="edo.dmp.v1",
        description=(
            "A collection of statements defining the plan for an assay, a "
            "measurement, or any activity having as result a publishable "
            "knowledge (Context Map §4). The maDMP first payload (CF1-001)."
        ),
    ))
    return registry
