"""Tests for the pub/sub registry (``regimo_core.registry``)."""

from __future__ import annotations

import json

import pytest

from regimo_core.registry import (
    Publication,
    PubSubRegistry,
    RegistryError,
    SocketSpec,
    Subscription,
    TopicSpec,
    communication_model,
)


@pytest.fixture()
def registry() -> PubSubRegistry:
    r = PubSubRegistry()
    r.register_socket(SocketSpec(socket_id="socket-rdmo", name="RDMO socket"))
    r.register_socket(SocketSpec(socket_id="socket-ux", name="UX socket"))
    r.declare_topic(
        TopicSpec(name="edo.projects.v1", schema_id="edo.projects.v1")
    )
    r.declare_topic(TopicSpec(name="edo.dmp.v1", schema_id="madmp-edo"))
    return r


def test_register_duplicate_socket_rejected(registry: PubSubRegistry) -> None:
    with pytest.raises(RegistryError, match="already registered"):
        registry.register_socket(SocketSpec(socket_id="socket-rdmo", name="again"))


def test_declare_duplicate_topic_rejected(registry: PubSubRegistry) -> None:
    with pytest.raises(RegistryError, match="already declared"):
        registry.declare_topic(TopicSpec(name="edo.projects.v1", schema_id="x"))


def test_blank_identifiers_rejected() -> None:
    r = PubSubRegistry()
    with pytest.raises(RegistryError):
        r.register_socket(SocketSpec(socket_id="  ", name="x"))
    with pytest.raises(RegistryError):
        r.declare_topic(TopicSpec(name="", schema_id="x"))


def test_publish_route_requires_known_socket_and_topic(
    registry: PubSubRegistry,
) -> None:
    with pytest.raises(RegistryError, match="unknown socket"):
        registry.publish_route("socket-nope", "edo.projects.v1")
    with pytest.raises(RegistryError, match="unknown topic"):
        registry.publish_route("socket-rdmo", "edo.nope.v1")


def test_subscribe_requires_known_socket_and_topic(
    registry: PubSubRegistry,
) -> None:
    with pytest.raises(RegistryError, match="unknown socket"):
        registry.subscribe("socket-nope", "edo.projects.v1")
    with pytest.raises(RegistryError, match="unknown topic"):
        registry.subscribe("socket-ux", "edo.nope.v1")


def test_duplicate_subscription_rejected(registry: PubSubRegistry) -> None:
    registry.subscribe("socket-ux", "edo.projects.v1")
    with pytest.raises(RegistryError, match="already subscribes"):
        registry.subscribe("socket-ux", "edo.projects.v1")


def test_duplicate_publication_is_idempotent(registry: PubSubRegistry) -> None:
    registry.publish_route("socket-rdmo", "edo.projects.v1")
    registry.publish_route("socket-rdmo", "edo.projects.v1")
    assert registry.publications("socket-rdmo") == [
        Publication(socket_id="socket-rdmo", topic="edo.projects.v1")
    ]


def test_introspection_queries(registry: PubSubRegistry) -> None:
    registry.publish_route("socket-rdmo", "edo.projects.v1")
    registry.publish_route("socket-rdmo", "edo.dmp.v1")
    registry.subscribe("socket-ux", "edo.projects.v1", handler=lambda m: m)

    assert [p.topic for p in registry.publications("socket-rdmo")] == [
        "edo.projects.v1",
        "edo.dmp.v1",
    ]
    assert registry.subscribers("edo.projects.v1") == ["socket-ux"]
    assert registry.subscribers("edo.dmp.v1") == []
    subs = registry.subscriptions("socket-ux")
    assert subs == [
        Subscription(socket_id="socket-ux", topic="edo.projects.v1",
                     handler=subs[0].handler)
    ]
    assert subs[0].handler is not None  # handler round-trips on the object


def test_dict_round_trip(registry: PubSubRegistry) -> None:
    registry.publish_route("socket-rdmo", "edo.projects.v1")
    registry.subscribe("socket-ux", "edo.projects.v1")

    snapshot = registry.to_dict()
    # must be JSON-serialisable (handlers excluded)
    json.dumps(snapshot)

    rebuilt = PubSubRegistry.from_dict(snapshot)
    assert rebuilt.topics() == registry.topics()
    assert rebuilt.sockets() == registry.sockets()
    assert rebuilt.publications() == registry.publications()
    assert rebuilt.subscriptions() == [
        Subscription(socket_id="socket-ux", topic="edo.projects.v1", handler=None)
    ]


def test_queries_validate_known_socket(registry: PubSubRegistry) -> None:
    with pytest.raises(RegistryError, match="unknown socket"):
        registry.publications("socket-nope")
    with pytest.raises(RegistryError, match="unknown socket"):
        registry.subscriptions("socket-nope")


def test_events_declared_in_communication_model() -> None:
    """regimo-core is the first registered socket (Phase 2 migration)."""
    from regimo_core.sync import events

    model = events.COMMUNICATION_MODEL
    assert model.topic(events.PROJECTS_TOPIC).schema_id == events.SCHEMA_ID
    assert model.topic(events.SYNC_TOPIC).schema_id == "edo.sync.v1"
    # regimo-core publishes both sync topics
    assert {p.topic for p in model.publications("regimo-core")} == {
        events.PROJECTS_TOPIC,
        events.SYNC_TOPIC,
    }
    # socket-ux consumes every declared edo.* topic (CF1-012 pattern)
    for topic in model.topics():
        assert "socket-ux" in model.subscribers(topic.name)


def test_crate_topic_declared_in_communication_model() -> None:
    """socket-ux's crate announcements are on-model (no off-model publish)."""
    model = communication_model()
    topic = model.topic("edo.crate.v1")
    assert topic.schema_id == "ro-crate-1.1"
    # socket-ux is the publisher; per CF1-012 it also consumes every topic
    assert "edo.crate.v1" in {p.topic for p in model.publications("socket-ux")}
    assert "socket-ux" in model.subscribers("edo.crate.v1")


def test_sms_socket_declared_declaratively() -> None:
    """Second socket proves the registry generalises beyond regimo-core.

    Declarative-only: identity in the registry, routes come with the SMS
    adapter work itself (no invented API facts).
    """
    from regimo_core.sync import events

    model = events.COMMUNICATION_MODEL
    sms = model.sockets()
    sms_ids = {s.socket_id for s in sms}
    assert {"regimo-core", "socket-ux", "socket-sms"} <= sms_ids
    # no routes yet — declarative-only
    assert model.publications("socket-sms") == []
    assert model.subscriptions("socket-sms") == []
