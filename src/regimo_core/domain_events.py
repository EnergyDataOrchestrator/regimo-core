"""Domain events for cross-context flow on the bus (Phase 3).

The events the *core domain* announces — as opposed to the sync diagnostics
in :mod:`regimo_core.sync.events` (infrastructure heartbeat). Declared in the
communication model like every topic; the payload/header pattern follows
:class:`regimo_core.sync.events.SyncEvent`.

Today: :class:`TransformationVerified` — published when a round-trip crate
updates a transformation's verify status, so sockets (socket-ux included)
can follow verification state without polling the crate tree. Publishing is
wired by the participating sockets; this module only declares the event and
its envelope.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict

from regimo_core.interfaces.message import MessageHeader
from regimo_core.registry import communication_model

#: The declarative communication model of the bus (the registry is the SSOT).
COMMUNICATION_MODEL = communication_model()

#: Topic carrying transformation verification events (declared in the model).
TRANSFORMATIONS_TOPIC = COMMUNICATION_MODEL.topic("edo.transformations.v1").name

#: schema_id of the transformation-event payloads (declared with the topic).
SCHEMA_ID = COMMUNICATION_MODEL.topic("edo.transformations.v1").schema_id

#: socket_id of the publishing component in the message headers.
SOCKET_ID = "regimo-core"


@dataclass
class TransformationVerified:
    """One transformation's verify status changed (round-trip evidence)."""

    key: str                       # <source>__to__<target>
    status: str                    # VerifyStatus.value (see regimo_core.domain)
    deviation_count: int = 0
    crate: str = ""                # provenance pointer
    verified_utc: str = ""

    def payload(self) -> Dict[str, Any]:
        return {
            "event": "transformation.verified",
            "transformation": {
                "key": self.key,
                "status": self.status,
                "deviation_count": self.deviation_count,
                "crate": self.crate,
                "verified_utc": self.verified_utc,
            },
        }

    def header(self, ontology_uri: str = "") -> MessageHeader:
        lineage = (f"{SOCKET_ID} -> {self.key} -> {SCHEMA_ID}"
                   if not self.crate else
                   f"{SOCKET_ID} -> {self.key} -> {self.crate} -> {SCHEMA_ID}")
        return MessageHeader.from_time(
            socket_id=SOCKET_ID,
            project_id="",
            schema_id=SCHEMA_ID,
            ontology_uri=ontology_uri,
            lineage=lineage,
        )


def publish_transformation_verified(client: Any, event: TransformationVerified,
                                    ontology_uri: str = "") -> bool:
    """Best-effort publish via a ``BusClient``-like object; never raises."""
    if client is None:
        return False
    try:
        client.publish(TRANSFORMATIONS_TOPIC, event.payload(),
                       event.header(ontology_uri))
        return True
    except Exception as exc:  # bus problems must not break verification flows
        import logging
        logging.getLogger(__name__).warning(
            "bus publish failed for transformation.verified: %s", exc)
        return False
