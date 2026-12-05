"""Pub/sub registry — the declarative communication model of the bus.

Phase 2 of the DDD refactoring (Context Map §5): the registry of publishers
and subscribers lives in ``regimo_core`` (decided 2026-12-04). It is the
single place where the bus topology is declared:

* **Sockets** — the communicating components (``socket-rdmo``, ``socket-ux``,
  ``regimo-core``, …), each with a stable ``socket_id`` matching the
  ``socket_id`` header in :mod:`regimo_core.interfaces.message`.
* **Topics** — the named channels (``edo.projects.v1``, ``edo.sync.v1``,
  ``edo.dmp.v1``, …), each bound to the ``schema_id`` the payloads conform to.
* **Publications / subscriptions** — which socket produces on which topic and
  which socket consumes it.

The registry is deliberately transport-agnostic: Kafka wiring stays in
:mod:`regimo_core.lib.bus`. The registry adds validation and introspection on
top — publishing or subscribing on an undeclared topic is a loud
:class:`RegistryError` instead of a silent mis-route, and the whole topology
can be serialised (``to_dict``/``from_dict``) for CLI/TUI browsers and tests.

Handlers on :class:`Subscription` are optional so the registry works for pure
introspection; reactive dispatch through the attached handlers lives in
:meth:`regimo_core.socket.Socket.handle`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional


class RegistryError(ValueError):
    """Raised for invalid or conflicting registry operations."""


@dataclass(frozen=True)
class TopicSpec:
    """One bus topic and the schema its payloads conform to."""

    name: str
    schema_id: str
    description: str = ""


@dataclass(frozen=True)
class SocketSpec:
    """Identity of one communicating component."""

    socket_id: str
    name: str
    description: str = ""


@dataclass(frozen=True)
class Subscription:
    """One socket consuming one topic (handler optional, see module doc)."""

    socket_id: str
    topic: str
    handler: Optional[Callable[[Dict[str, Any]], Any]] = None


@dataclass(frozen=True)
class Publication:
    """One socket producing on one topic."""

    socket_id: str
    topic: str


def _require_identifier(kind: str, value: str) -> str:
    value = (value or "").strip()
    if not value:
        raise RegistryError(f"{kind} must be a non-empty string")
    return value


class PubSubRegistry:
    """In-memory registry of sockets, topics, publications, subscriptions."""

    def __init__(self) -> None:
        self._sockets: Dict[str, SocketSpec] = {}
        self._topics: Dict[str, TopicSpec] = {}
        self._publications: List[Publication] = []
        self._subscriptions: List[Subscription] = []

    # -- declarations ---------------------------------------------------------

    def register_socket(self, spec: SocketSpec) -> SocketSpec:
        """Declare a socket; duplicate ``socket_id`` is a conflict."""
        socket_id = _require_identifier("socket_id", spec.socket_id)
        if socket_id in self._sockets:
            raise RegistryError(f"socket already registered: {socket_id}")
        self._sockets[socket_id] = spec
        return spec

    def declare_topic(self, spec: TopicSpec) -> TopicSpec:
        """Declare a topic; duplicate ``name`` is a conflict."""
        name = _require_identifier("topic name", spec.name)
        if name in self._topics:
            raise RegistryError(f"topic already declared: {name}")
        self._topics[name] = spec
        return spec

    # -- routes ---------------------------------------------------------------

    def publish_route(self, socket_id: str, topic: str) -> Publication:
        """Declare that ``socket_id`` publishes on ``topic`` (both must exist)."""
        self._require_socket(socket_id)
        self._require_topic(topic)
        publication = Publication(socket_id=socket_id, topic=topic)
        if publication not in self._publications:
            self._publications.append(publication)
        return publication

    def subscribe(
        self,
        socket_id: str,
        topic: str,
        handler: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> Subscription:
        """Declare that ``socket_id`` consumes ``topic`` (both must exist)."""
        self._require_socket(socket_id)
        self._require_topic(topic)
        subscription = Subscription(socket_id=socket_id, topic=topic, handler=handler)
        if subscription in self._subscriptions:
            raise RegistryError(
                f"socket {socket_id} already subscribes to {topic}"
            )
        self._subscriptions.append(subscription)
        return subscription

    # -- introspection --------------------------------------------------------

    def sockets(self) -> List[SocketSpec]:
        return list(self._sockets.values())

    def topics(self) -> List[TopicSpec]:
        return list(self._topics.values())

    def topic(self, name: str) -> TopicSpec:
        """Look up one declared topic by name (loud on unknown names)."""
        return self._require_topic(name)

    def publications(self, socket_id: Optional[str] = None) -> List[Publication]:
        pubs = list(self._publications)
        if socket_id is not None:
            self._require_socket(socket_id)
            pubs = [p for p in pubs if p.socket_id == socket_id]
        return pubs

    def subscriptions(self, socket_id: Optional[str] = None) -> List[Subscription]:
        subs = list(self._subscriptions)
        if socket_id is not None:
            self._require_socket(socket_id)
            subs = [s for s in subs if s.socket_id == socket_id]
        return subs

    def subscribers(self, topic: str) -> List[str]:
        """Socket ids consuming ``topic``."""
        self._require_topic(topic)
        return [s.socket_id for s in self._subscriptions if s.topic == topic]

    # -- (de)serialisation ----------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        """JSON-serialisable snapshot (handlers are not serialised)."""
        return {
            "sockets": [vars(s) for s in self._sockets.values()],
            "topics": [vars(t) for t in self._topics.values()],
            "publications": [vars(p) for p in self._publications],
            "subscriptions": [
                {"socket_id": s.socket_id, "topic": s.topic}
                for s in self._subscriptions
            ],
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PubSubRegistry":
        """Rebuild a registry from :meth:`to_dict` output (handlers are lost)."""
        registry = cls()
        for raw in data.get("sockets", []):
            registry.register_socket(SocketSpec(**raw))
        for raw in data.get("topics", []):
            registry.declare_topic(TopicSpec(**raw))
        for raw in data.get("publications", []):
            registry.publish_route(raw["socket_id"], raw["topic"])
        for raw in data.get("subscriptions", []):
            registry.subscribe(raw["socket_id"], raw["topic"])
        return registry

    # -- validation helpers ---------------------------------------------------

    def _require_socket(self, socket_id: str) -> SocketSpec:
        spec = self._sockets.get((socket_id or "").strip())
        if spec is None:
            raise RegistryError(f"unknown socket: {socket_id}")
        return spec

    def _require_topic(self, topic: str) -> TopicSpec:
        spec = self._topics.get((topic or "").strip())
        if spec is None:
            raise RegistryError(f"unknown topic: {topic}")
        return spec


def communication_model() -> PubSubRegistry:
    r"""The bus communication model declared by regimo-core (Phase 2).

    regimo-core is the first registered socket: it publishes the RDMO sync
    events and every socket with the ``^edo\.`` topic pattern consumes them
    (notably socket-ux, CF1-012). ``edo.dmp.v1`` carries the maDMP first
    payload (CF1-001); its producers/consumers are declared by the sockets
    that participate in that round trip, not here.
    """
    registry = PubSubRegistry()
    registry.register_socket(
        SocketSpec(
            socket_id="regimo-core",
            name="regimo-core",
            description="Shared engine: RDMO pull, transform, Fuseki store, events.",
        )
    )
    registry.register_socket(
        SocketSpec(
            socket_id="socket-ux",
            name="socket-ux",
            description="Ontology-aware socket presenting the API for the front end.",
        )
    )
    # Declarative-only second socket (proves the registry generalises beyond
    # regimo-core): routes are declared when the SMS adapter work starts.
    registry.register_socket(
        SocketSpec(
            socket_id="socket-sms",
            name="socket-sms",
            description=(
                "Ontology-aware adapter for the Sensor Management System (SMS): "
                "ingests device/property descriptions (CF1-005/CF1-010), emits "
                "regimo-enriched sensor metadata."
            ),
        )
    )
    registry.declare_topic(
        TopicSpec(
            name="edo.projects.v1",
            schema_id="edo.projects.v1",
            description="Project lifecycle events of the RDMO pull (created/updated/removed).",
        )
    )
    registry.declare_topic(
        TopicSpec(
            name="edo.sync.v1",
            schema_id="edo.sync.v1",
            description="Sync-round diagnostics: one heartbeat event per engine round.",
        )
    )
    registry.declare_topic(
        TopicSpec(
            name="edo.dmp.v1",
            schema_id="madmp-edo",
            description="maDMP first payload (CF1-001 round trip).",
        )
    )
    registry.declare_topic(
        TopicSpec(
            name="edo.transformations.v1",
            schema_id="edo.transformations.v1",
            description=(
                "Transformation verification events (Phase 3): one event per "
                "round-trip crate that updates a transformation's verify status."
            ),
        )
    )
    # socket-ux announces served/committed RO-Crates here (CF3 entry points);
    # the payloads are RO-Crate 1.1 documents (schema_id matches the header
    # socket-ux already sends on this topic).
    registry.declare_topic(
        TopicSpec(
            name="edo.crate.v1",
            schema_id="ro-crate-1.1",
            description=(
                "RO-Crate announcements of socket-ux: crate.served on GET, "
                "crate.committed after an optimistic-concurrency commit."
            ),
        )
    )
    registry.publish_route("regimo-core", "edo.projects.v1")
    registry.publish_route("regimo-core", "edo.sync.v1")
    registry.publish_route("socket-ux", "edo.crate.v1")
    for topic in ("edo.projects.v1", "edo.sync.v1", "edo.dmp.v1",
                  "edo.transformations.v1", "edo.crate.v1"):
        registry.subscribe("socket-ux", topic)
    return registry
