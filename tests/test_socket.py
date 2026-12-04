"""Tests for the Socket framework (Phase 2, WP2).

Transport-free: a fake header-aware client stands in for the BusClient, so
the header contract is verified without Kafka.
"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

import pytest

from regimo_core.interfaces.message import MessageHeader
from regimo_core.registry import (
    RegistryError,
    SocketSpec,
    TopicSpec,
    communication_model,
)
from regimo_core.socket import (
    DEFAULT_ONTOLOGY_URI,
    Socket,
    SocketError,
)


def make_socket(**kwargs) -> Socket:
    return Socket(SocketSpec(socket_id="socket-test", name="socket-test",
                             description="test socket"), **kwargs)


def registered_socket() -> Socket:
    return make_socket().emits("edo.test.v1", spec_ref="some-transform").register(
        make_registry())


def make_registry():
    registry = communication_model()
    registry.declare_topic(
        TopicSpec(name="edo.test.v1", schema_id="test-schema",
                  description="topic for socket framework tests"))
    return registry


class FakeClient:
    """Records publishes; duck-types ``BusClient.publish``."""

    def __init__(self) -> None:
        self.calls: List[Tuple[str, Dict[str, Any], MessageHeader, bool]] = []

    def publish(self, topic, payload, header, flush=True) -> None:
        self.calls.append((topic, payload, header, flush))


# -- wiring -------------------------------------------------------------------

def test_fluent_wiring_records_maps() -> None:
    socket = registered_socket()
    assert [m.topic for m in socket.emit_maps()] == ["edo.test.v1"]
    assert socket.emit_maps()[0].spec_ref == "some-transform"


def test_duplicate_emit_map_is_loud() -> None:
    socket = make_socket().emits("edo.test.v1")
    with pytest.raises(SocketError, match="already has an emit map"):
        socket.emits("edo.test.v1")


def test_duplicate_ingest_map_is_loud() -> None:
    socket = make_socket().ingests("edo.test.v1")
    with pytest.raises(SocketError, match="already has an ingest map"):
        socket.ingests("edo.test.v1")


def test_ingest_handler_reaches_registry() -> None:
    def handler(payload: Dict[str, Any]) -> None:
        raise AssertionError("not dispatched (Phase 3)")

    registry = make_registry()
    make_socket().ingests("edo.test.v1", handler=handler).register(registry)
    subs = registry.subscriptions("socket-test")
    assert len(subs) == 1
    assert subs[0].handler is handler


# -- reactive dispatch ----------------------------------------------------------


def test_handle_dispatches_to_ingest_handler() -> None:
    seen: List[Dict[str, Any]] = []
    socket = (make_socket()
              .ingests("edo.test.v1", spec_ref="answers__to__madmp",
                       handler=seen.append)
              .register(make_registry()))
    result = socket.handle("edo.test.v1", {"project_id": "4"})
    assert seen == [{"project_id": "4"}]
    assert result is None  # list.append returns None, passed through


def test_handle_returns_handler_result() -> None:
    def rpc(payload: Dict[str, Any]) -> Dict[str, Any]:
        return {"echo": payload}

    socket = make_socket().ingests("edo.test.v1", handler=rpc).register(
        make_registry())
    assert socket.handle("edo.test.v1", {"q": 1}) == {"echo": {"q": 1}}


def test_handle_on_unknown_ingest_topic_is_loud() -> None:
    socket = make_socket().ingests("edo.test.v1", handler=lambda p: p).register(
        make_registry())
    with pytest.raises(SocketError, match="no ingest map for topic"):
        socket.handle("edo.other.v1", {})


def test_handle_without_handler_is_loud() -> None:
    socket = make_socket().ingests("edo.test.v1").register(make_registry())
    with pytest.raises(SocketError, match="without a handler"):
        socket.handle("edo.test.v1", {})


def test_handle_before_register_is_loud() -> None:
    socket = make_socket().ingests("edo.test.v1", handler=lambda p: p)
    with pytest.raises(SocketError, match="not registered"):
        socket.handle("edo.test.v1", {})


def test_handler_exception_propagates_to_consuming_loop() -> None:
    def broken(payload: Dict[str, Any]) -> None:
        raise ValueError("external system rejected the call")

    socket = make_socket().ingests("edo.test.v1", handler=broken).register(
        make_registry())
    with pytest.raises(ValueError, match="external system"):
        socket.handle("edo.test.v1", {})


# -- handler attachment ---------------------------------------------------------


def test_handles_attaches_handler_to_declared_ingest() -> None:
    socket = (make_socket().ingests("edo.test.v1", spec_ref="answers__to__madmp")
              .handles("edo.test.v1", lambda p: p)
              .register(make_registry()))
    assert socket.ingest_maps()[0].handler is not None
    assert socket.handle("edo.test.v1", {"x": 1}) == {"x": 1}


def test_handles_on_undeclared_ingest_is_loud() -> None:
    socket = make_socket().emits("edo.test.v1")
    with pytest.raises(SocketError, match="no ingest map for topic"):
        socket.handles("edo.test.v1", lambda p: p)


def test_handles_after_register_is_loud() -> None:
    socket = make_socket().ingests("edo.test.v1", handler=lambda p: p).register(
        make_registry())
    with pytest.raises(SocketError, match="declare handlers before register"):
        socket.handles("edo.test.v1", lambda p: p)


def test_handler_reaches_registry_via_handles() -> None:
    def handler(payload: Dict[str, Any]) -> None:
        return None

    registry = make_registry()
    make_socket().ingests("edo.test.v1").handles("edo.test.v1", handler).register(
        registry)
    assert registry.subscriptions("socket-test")[0].handler is handler


# -- registration ---------------------------------------------------------------

def test_register_declares_routes_in_registry() -> None:
    registry = make_registry()
    registered_socket()  # separate instance; re-register on our registry:
    socket = make_socket().emits("edo.test.v1").register(registry)
    assert {p.topic for p in registry.publications("socket-test")} == {"edo.test.v1"}
    assert registry.subscriptions("socket-test") == []
    assert socket.declaration()["socket_id"] == "socket-test"


def test_register_on_undeclared_topic_is_loud() -> None:
    registry = communication_model()  # edo.test.v1 NOT declared here
    with pytest.raises(RegistryError, match="unknown topic"):
        make_socket().emits("edo.test.v1").register(registry)


# -- publish --------------------------------------------------------------------

def test_publish_builds_the_header_contract() -> None:
    socket = registered_socket()
    client = FakeClient()
    header = socket.publish(client, "edo.test.v1", {"dmp": {}}, project_id="4")
    assert len(client.calls) == 1
    topic, payload, sent, flush = client.calls[0]
    assert topic == "edo.test.v1"
    assert payload == {"dmp": {}}
    assert flush is True
    assert sent.to_dict() == header.to_dict()
    assert header.socket_id == "socket-test"
    assert header.schema_id == "test-schema"  # from the registry declaration
    assert header.ontology_uri == DEFAULT_ONTOLOGY_URI
    assert header.project_id == "4"


def test_publish_default_lineage_names_spec_ref() -> None:
    socket = registered_socket()
    client = FakeClient()
    header = socket.publish(client, "edo.test.v1", {}, project_id="4")
    assert header.lineage == "socket-test#4 -> some-transform -> test-schema"


def test_publish_without_spec_ref_defaults_to_identity() -> None:
    socket = make_socket().emits("edo.test.v1").register(make_registry())
    header = socket.publish(FakeClient(), "edo.test.v1", {}, project_id="7")
    assert header.lineage == "socket-test#7 -> identity -> test-schema"


def test_explicit_lineage_overrides_default() -> None:
    socket = registered_socket()
    header = socket.publish(FakeClient(), "edo.test.v1", {}, project_id="4",
                            lineage="rdmo#4 -> madmp-exporter")
    assert header.lineage == "rdmo#4 -> madmp-exporter"


def test_publish_without_register_is_loud() -> None:
    socket = make_socket().emits("edo.test.v1")
    with pytest.raises(SocketError, match="not registered"):
        socket.publish(FakeClient(), "edo.test.v1", {}, project_id="4")


def test_publish_on_undeclared_emit_topic_is_loud() -> None:
    socket = registered_socket()
    with pytest.raises(SocketError, match="no emit map"):
        socket.publish(FakeClient(), "edo.dmp.v1", {}, project_id="4")


# -- declaration ------------------------------------------------------------------

def test_declaration_shape() -> None:
    socket = (make_socket()
              .ingests("edo.projects.v1", spec_ref="edo.projects.v1")
              .emits("edo.test.v1", spec_ref="some-transform"))
    decl = socket.declaration()
    assert decl["socket_id"] == "socket-test"
    assert decl["ontology_uri"] == DEFAULT_ONTOLOGY_URI
    assert decl["ingest"] == [{"topic": "edo.projects.v1",
                               "spec_ref": "edo.projects.v1"}]
    assert decl["emit"] == [{"topic": "edo.test.v1",
                             "spec_ref": "some-transform"}]
