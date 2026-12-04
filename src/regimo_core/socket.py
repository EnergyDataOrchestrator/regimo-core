"""Socket framework — the ontology-aware transformer abstraction (Phase 2, WP2).

A **socket** is a communicating component of the orchestrator: an
ontology-aware transformer between knowledge sources, sinks and the bus
(Context Map, Phase 2). The framework extracts what today lives in ad-hoc
paths (:mod:`components.utils.lib.kafka.roundtrip_madmp`, the TUI drivers)
into one declarative abstraction in the shared kernel:

* **Identity** — a :class:`~regimo_core.registry.SocketSpec` in the pub/sub
  registry (the registry is the single source of the communication model).
* **Ingest maps** — the topics a socket consumes, each optionally naming the
  transformation (``spec_ref``) that maps incoming payloads towards the
  internal representation (the *regimo* interlingua).
* **Emit maps** — the topics a socket produces, each optionally naming the
  transformation that produced the outgoing payload.

Wiring is **loud**: a map on an undeclared topic, a duplicate map, or a
publish without a registered emit route raises instead of silently
mis-routing. Transport stays out of the framework — :meth:`Socket.publish`
accepts any header-aware client (e.g. :class:`regimo_core.lib.bus.BusClient`)
and builds the ontology-aware :class:`~regimo_core.interfaces.message.MessageHeader`
from the socket identity plus the topic's declared ``schema_id``.

The reactive half is :meth:`Socket.handle`: an incoming bus event is
dispatched to the handler attached to the matching ingest map (a remote
procedure call on the external system behind the socket). Handlers must be
attached while the socket is still ``declared`` — the registry keeps a
consistent snapshot of the communication model, so mutating a subscription
after registration is a loud :class:`SocketError`, not a silent drift.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Callable, Dict, List, Optional

from regimo_core.interfaces.message import MessageHeader
from regimo_core.registry import PubSubRegistry, SocketSpec

__all__ = [
    "DEFAULT_ONTOLOGY_URI",
    "EmitMap",
    "IngestMap",
    "Socket",
    "SocketError",
]

#: URI of the ontology the payloads conform to (the regimo interlingua) —
#: the default ``ontology_uri`` header of every socket that does not pin its own.
DEFAULT_ONTOLOGY_URI = "https://github.com/EnergyDataOrchestrator/regimo-ontology"


class SocketError(RuntimeError):
    """Raised for invalid socket wiring or unregistered publish attempts."""


@dataclass(frozen=True)
class EmitMap:
    """One produced topic.

    ``spec_ref`` names the transformation that produced the outgoing payload
    (a registry key such as ``answers__to__madmp``, an engine name such as
    ``madmp-exporter``, or empty when the payload is passed through as-is).
    It becomes the middle hop of the default ``lineage`` header.
    """

    topic: str
    spec_ref: str = ""


@dataclass(frozen=True)
class IngestMap:
    """One consumed topic.

    ``spec_ref`` names the transformation applied to incoming payloads on the
    way towards the internal representation. ``handler`` is the reactive half:
    the callable invoked by :meth:`Socket.handle` when an event arrives on
    this topic (attach via ``ingests(..., handler=...)`` or :meth:`Socket.handles`).
    """

    topic: str
    spec_ref: str = ""
    handler: Optional[Callable[[Dict[str, Any]], Any]] = None


class Socket:
    """A communicating component: identity + ingest maps + emit maps.

    Built fluently, then registered against the pub/sub registry::

        socket = (
            Socket(SocketSpec(socket_id="socket-rdmo", name="socket-rdmo"))
            .emits("edo.dmp.v1", spec_ref="madmp-exporter")
            .register(communication_model())
        )
        socket.publish(client, "edo.dmp.v1", payload, project_id="4")

    Registering declares the socket, its publication routes and its
    subscriptions in the registry — the same declarations the topology
    browsers and tests introspect. Publishing without registering (or on a
    topic without an emit map) is a loud :class:`SocketError`.
    """

    def __init__(self, spec: SocketSpec,
                 ontology_uri: str = DEFAULT_ONTOLOGY_URI) -> None:
        self._spec = spec
        self.ontology_uri = ontology_uri
        self._emit: Dict[str, EmitMap] = {}
        self._ingest: Dict[str, IngestMap] = {}
        self._registry: Optional[PubSubRegistry] = None

    # -- aggregate lifecycle (Phase 3) ------------------------------------------

    class State:
        """Aggregate lifecycle: declared (maps wired) → registered."""

        DECLARED = "declared"
        REGISTERED = "registered"

    @property
    def state(self) -> str:
        """``declared`` until :meth:`register` succeeds, then ``registered``."""
        return self.State.REGISTERED if self._registry is not None \
            else self.State.DECLARED

    def subscriptions(self) -> List[IngestMap]:
        """The declared subscriptions (identity + maps + subscriptions in
        ONE boundary); empty until :meth:`ingests` declares them."""
        return self.ingest_maps()

    def assert_registered(self) -> None:
        """Loud precondition for any bus interaction."""
        self._require_registered()

    # -- fluent wiring --------------------------------------------------------

    @property
    def socket_id(self) -> str:
        return self._spec.socket_id

    @property
    def registry(self) -> PubSubRegistry:
        """The registry this socket is registered against (loud if not)."""
        return self._require_registered()

    def emits(self, topic: str, spec_ref: str = "") -> "Socket":
        """Declare a publication route; duplicate topics are a conflict."""
        if topic in self._emit:
            raise SocketError(
                f"socket {self.socket_id} already has an emit map for {topic!r}")
        self._emit[topic] = EmitMap(topic=topic, spec_ref=spec_ref)
        return self

    def ingests(self, topic: str, spec_ref: str = "",
                handler: Optional[Callable[[Dict[str, Any]], Any]] = None) -> "Socket":
        """Declare a subscription; duplicate topics are a conflict."""
        if topic in self._ingest:
            raise SocketError(
                f"socket {self.socket_id} already has an ingest map for {topic!r}")
        self._ingest[topic] = IngestMap(topic=topic, spec_ref=spec_ref,
                                        handler=handler)
        return self

    def handles(self, topic: str,
                handler: Callable[[Dict[str, Any]], Any]) -> "Socket":
        """Attach (or replace) the reactive handler of a declared ingest map.

        The registry keeps a consistent snapshot of the communication model,
        so handlers must be attached while the socket is still ``declared``;
        after :meth:`register` this is a loud :class:`SocketError`.
        """
        if self._registry is not None:
            raise SocketError(
                f"socket {self.socket_id} is already registered; declare "
                f"handlers before register(registry)")
        ingest = self._ingest.get(topic)
        if ingest is None:
            raise SocketError(
                f"socket {self.socket_id} has no ingest map for topic {topic!r} "
                f"(declared ingests: {sorted(self._ingest) or 'none'})")
        self._ingest[topic] = replace(ingest, handler=handler)
        return self

    # -- reactive dispatch ----------------------------------------------------

    def handle(self, topic: str, payload: Dict[str, Any]) -> Any:
        """Dispatch an incoming bus event to the matching ingest handler.

        This is the receiving counterpart of :meth:`publish` and stays
        transport-free: the consuming loop (Kafka or tests) receives the raw
        event and hands it over here. Loud on every mis-wiring — an unknown
        topic, a handler-less subscription or an unregistered socket raises
        :class:`SocketError` instead of silently dropping the event. The
        handler's return value is passed through to the caller (the consuming
        loop decides whether it becomes a reply publication).
        """
        self._require_registered()
        ingest = self._ingest.get(topic)
        if ingest is None:
            raise SocketError(
                f"socket {self.socket_id} has no ingest map for topic {topic!r} "
                f"(declared ingests: {sorted(self._ingest) or 'none'})")
        if ingest.handler is None:
            raise SocketError(
                f"socket {self.socket_id} subscribes to {topic!r} without a "
                f"handler; attach one with handles({topic!r}, handler)")
        return ingest.handler(payload)

    # -- registration ---------------------------------------------------------

    def register(self, registry: PubSubRegistry) -> "Socket":
        """Declare identity + routes in the registry (topics must exist there).

        The registry stays the single source of the communication model: a map
        on an undeclared topic surfaces as a loud :class:`RegistryError` here,
        not as a silent mis-route on the bus.
        """
        registry.register_socket(self._spec)
        for emit in self._emit.values():
            registry.publish_route(self.socket_id, emit.topic)
        for ingest in self._ingest.values():
            registry.subscribe(self.socket_id, ingest.topic, ingest.handler)
        self._registry = registry
        return self

    # -- transport ------------------------------------------------------------

    def publish(self, client: Any, topic: str, payload: Dict[str, Any], *,
                project_id: str, lineage: Optional[str] = None,
                flush: bool = True) -> MessageHeader:
        """Publish ``payload`` on ``topic`` through ``client``.

        The header is derived — never hand-rolled again: ``socket_id`` and
        ``ontology_uri`` from this socket, ``schema_id`` from the topic's
        registry declaration, ``lineage`` defaulting to
        ``<socket_id>#<project_id> -> <spec_ref|identity> -> <schema_id>``.
        ``client`` is duck-typed (any object with
        ``publish(topic, payload, header, flush=...)`` — e.g. BusClient).
        """
        registry = self._require_registered()
        emit = self._emit.get(topic)
        if emit is None:
            raise SocketError(
                f"socket {self.socket_id} has no emit map for topic {topic!r} "
                f"(declared emits: {sorted(self._emit) or 'none'})")
        schema_id = registry.topic(topic).schema_id
        header = MessageHeader.from_time(
            socket_id=self.socket_id,
            project_id=project_id,
            schema_id=schema_id,
            ontology_uri=self.ontology_uri,
            lineage=lineage or self._default_lineage(project_id, emit, schema_id),
        )
        client.publish(topic, payload, header, flush=flush)
        return header

    # -- introspection --------------------------------------------------------

    def emit_maps(self) -> List[EmitMap]:
        return list(self._emit.values())

    def ingest_maps(self) -> List[IngestMap]:
        return list(self._ingest.values())

    def declaration(self) -> Dict[str, Any]:
        """JSON-serialisable snapshot for crate records and topology browsers."""
        return {
            "socket_id": self.socket_id,
            "name": self._spec.name,
            "ontology_uri": self.ontology_uri,
            "ingest": [{"topic": m.topic, "spec_ref": m.spec_ref}
                       for m in self._ingest.values()],
            "emit": [{"topic": m.topic, "spec_ref": m.spec_ref}
                     for m in self._emit.values()],
        }

    # -- internals ------------------------------------------------------------

    def _require_registered(self) -> PubSubRegistry:
        if self._registry is None:
            raise SocketError(
                f"socket {self.socket_id} is not registered; call "
                f"register(registry) before publishing")
        return self._registry

    def _default_lineage(self, project_id: str, emit: EmitMap,
                         schema_id: str) -> str:
        hop = emit.spec_ref or "identity"
        return f"{self.socket_id}#{project_id} -> {hop} -> {schema_id}"
