"""Semantic events published by regimo-core on the databus.

Whenever the sync detects a change on the RDMO side (project created, updated
or removed), one event is published to ``edo.projects.v1`` with the shared
ontology-aware header contract (``regimo_core.interfaces.message``). The
sockets — notably socket-ux for the front-end project list — treat these
events accordingly; the payloads stay small (metadata only, no maDMP).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Optional

from regimo_core.interfaces.message import MessageHeader
from regimo_core.registry import communication_model

#: The declarative communication model of the bus (Phase 2, DDD refactoring):
#: regimo-core is the first registered socket; ``edo.projects.v1`` and
#: ``edo.sync.v1`` are declared topics it publishes, socket-ux consumes them.
COMMUNICATION_MODEL = communication_model()

#: Topic for project lifecycle events of the RDMO pull (declared in
#: :data:`COMMUNICATION_MODEL` — the registry is the single source).
PROJECTS_TOPIC = COMMUNICATION_MODEL.topic("edo.projects.v1").name

#: Topic for sync-round diagnostics: one event per engine round (a heartbeat
#: with the round's outcome), so the UI can show that the sync is alive and
#: what it skipped — not only what it changed. Declared in
#: :data:`COMMUNICATION_MODEL`.
SYNC_TOPIC = COMMUNICATION_MODEL.topic("edo.sync.v1").name

#: socket_id of this component in the message headers.
SOCKET_ID = "regimo-core"

#: schema_id carried in the message headers (declared with the topic).
SCHEMA_ID = COMMUNICATION_MODEL.topic("edo.projects.v1").schema_id

EventKind = Literal["project.created", "project.updated", "project.removed"]


@dataclass
class SyncEvent:
    """One change on the RDMO side, ready for the bus and the log."""

    kind: EventKind
    project_id: int
    title: str
    project_iri: str = ""
    plan_digest_sha256: str = ""  # maDMP(+SMS extras) content digest
    graph_sha256: str = ""  # artifact content digest (skolemized Turtle)

    def payload(self) -> dict[str, Any]:
        return {
            "event": self.kind,
            "project": {
                "id": self.project_id,
                "title": self.title,
                "project_iri": self.project_iri,
                "plan_digest_sha256": self.plan_digest_sha256,
                "graph_sha256": self.graph_sha256,
            },
        }

    def header(self, ontology_uri: str = "") -> MessageHeader:
        lineage = f"rdmo#{self.project_id} -> madmp-exporter -> agnostic-trip -> fuseki"
        return MessageHeader.from_time(
            socket_id=SOCKET_ID,
            project_id=str(self.project_id),
            schema_id=SCHEMA_ID,
            ontology_uri=ontology_uri,
            lineage=lineage,
        )


def publish_event(client: Any, event: SyncEvent, ontology_uri: str = "") -> bool:
    """Best-effort publish via a ``BusClient``-like object; never raises."""
    if client is None:
        return False
    try:
        client.publish(PROJECTS_TOPIC, event.payload(), event.header(ontology_uri))
        return True
    except Exception as exc:  # bus problems must not break the sync
        import logging
        logging.getLogger(__name__).warning(
            "bus publish failed for %s: %s", event.kind, exc)
        return False


def publish_round_event(client: Any, result: Any, duration_ms: int = 0,
                        ontology_uri: str = "",
                        plans: Optional[list[dict[str, str]]] = None) -> bool:
    """Announce the outcome of one sync round on :data:`SYNC_TOPIC`.

    ``result`` is a ``SyncResult`` (duck-typed to avoid a circular import).
    Published every round — also when nothing changed — so the round acts as
    a heartbeat; skipped projects (export/transform failures) are listed with
    their reasons, which the change events alone never show. ``plans`` lists
    the per-project plan/artifact digests so consumers (e.g. the ADP digest
    badge) can follow them without extra round trips.
    """
    if client is None:
        return False
    payload = {
        "event": "sync.round",
        "stats": {
            "created": len(result.created),
            "updated": len(result.updated),
            "removed": len(result.removed),
            "skipped": len(result.skipped),
            "graph_replaced": result.graph_replaced,
            "store_mode": getattr(result, "store_mode", ""),
        },
        "skipped": [
            {"project_id": project_id, "reason": reason}
            for project_id, reason in result.skipped
        ],
        "plans": plans or [],
        "duration_ms": duration_ms,
    }
    header = MessageHeader.from_time(
        socket_id=SOCKET_ID,
        project_id="",
        schema_id=SYNC_TOPIC,
        ontology_uri=ontology_uri,
        lineage="rdmo -> madmp-exporter -> agnostic-trip -> fuseki -> sync",
    )
    try:
        client.publish(SYNC_TOPIC, payload, header)
        return True
    except Exception as exc:  # bus problems must not break the sync
        import logging
        logging.getLogger(__name__).warning(
            "bus publish failed for sync.round: %s", exc)
        return False


class LoggingPublisher:
    """Fallback publisher used when no Kafka broker is configured."""

    def publish(self, topic: str, payload: dict, header: MessageHeader) -> None:
        import logging
        logging.getLogger(__name__).info(
            "bus event (no producer): %s %s %s", topic, header.to_dict(), payload)


def optional_bus_publisher(bootstrap_servers: str) -> Optional[Any]:
    """A ``BusClient`` when a broker is configured, else a logging stub.

    The broker is contacted lazily by confluent-kafka; an unreachable broker
    surfaces as a warning at publish time (see :func:`publish_event`), not as
    a crash of the sync loop.
    """
    if not bootstrap_servers:
        return LoggingPublisher()
    from regimo_core.lib.bus import BusClient
    return BusClient(bootstrap_servers=bootstrap_servers, group_id=SOCKET_ID)
