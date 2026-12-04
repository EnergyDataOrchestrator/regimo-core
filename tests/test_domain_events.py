"""Tests for the Phase-3 domain events and the notification registry."""

from __future__ import annotations

import pytest

from regimo_core.domain_events import (
    SCHEMA_ID,
    SOCKET_ID,
    TRANSFORMATIONS_TOPIC,
    TransformationVerified,
)
from regimo_core.notifications import (
    NotificationError,
    NotificationRegistry,
    NotificationSpec,
    notification_registry,
)


class FakeClient:
    def __init__(self) -> None:
        self.calls = []

    def publish(self, topic, payload, header) -> None:
        self.calls.append((topic, payload, header))


# -- TransformationVerified ----------------------------------------------------

def test_event_payload_and_header_contract() -> None:
    event = TransformationVerified(key="answers__to__madmp", status="parity-identical",
                                   crate="crate-1", verified_utc="2026-12-04T12:00:00Z")
    payload = event.payload()
    assert payload["event"] == "transformation.verified"
    assert payload["transformation"]["key"] == "answers__to__madmp"
    header = event.header()
    assert header.socket_id == SOCKET_ID == "regimo-core"
    assert header.schema_id == SCHEMA_ID == "edo.transformations.v1"
    assert "answers__to__madmp" in header.lineage


def test_publish_best_effort_never_raises() -> None:
    event = TransformationVerified(key="a__to__b", status="unverified")

    class Broken:
        def publish(self, *a, **k) -> None:
            raise RuntimeError("no bus")

    assert publish_helper(Broken(), event) is False
    assert publish_helper(None, event) is False
    client = FakeClient()
    assert publish_helper(client, event) is True
    assert client.calls[0][0] == TRANSFORMATIONS_TOPIC


def publish_helper(client, event):
    from regimo_core.domain_events import publish_transformation_verified
    return publish_transformation_verified(client, event)


def test_topic_is_declared_in_the_communication_model() -> None:
    # TRANSFORMATIONS_TOPIC lookup at import time already proves declaration;
    # assert the declared metadata is sane here.
    model = pytest.importorskip("regimo_core.registry").communication_model()
    topic = model.topic(TRANSFORMATIONS_TOPIC)
    assert topic.schema_id == "edo.transformations.v1"


# -- notification registry ---------------------------------------------------------

def test_dmp_is_the_first_registered_kind() -> None:
    registry = notification_registry()
    dmp = registry.kind("dmp")
    assert dmp.schema_id == "madmp-lightmodel"
    assert dmp.topic == "edo.dmp.v1"
    assert [s.notification_id for s in registry.kinds()] == ["dmp"]


def test_unknown_kind_is_loud() -> None:
    with pytest.raises(NotificationError, match="unknown notification kind"):
        notification_registry().kind("orcid")


def test_duplicate_kind_is_loud() -> None:
    registry = NotificationRegistry()
    spec = NotificationSpec(notification_id="dmp", name="DMP",
                            schema_id="madmp-lightmodel", topic="edo.dmp.v1")
    registry.register(spec)
    with pytest.raises(NotificationError, match="already registered"):
        registry.register(spec)


def test_empty_id_is_loud() -> None:
    with pytest.raises(NotificationError, match="non-empty"):
        NotificationRegistry().register(NotificationSpec(
            notification_id="", name="x", schema_id="s", topic="t"))


def test_serialisation_roundtrip() -> None:
    registry = notification_registry()
    restored = NotificationRegistry.from_dict(registry.to_dict())
    assert restored.to_dict() == registry.to_dict()
