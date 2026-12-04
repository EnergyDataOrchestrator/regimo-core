"""Core-domain aggregates (Phase 3 of the DDD refactoring).

Aggregates are the consistency boundaries of the core domain. Two roots,
per the Context Map §5:

* :class:`Transformation` — one transformation of the registry
  (``schema/transformations/<source>__to__<target>/``) together with its
  **verify status** and **provenance** (the round-trip crates that
  substantiate it). The invariant it guards: a verification may only be
  recorded for the transformation it belongs to, and the parity verdict of
  the crate evidence is the single source of the status.
* :class:`Socket` aggregate semantics live in the socket framework
  (:class:`regimo_core.socket.Socket`) — identity + maps + subscriptions in
  one boundary, with the declared → registered lifecycle.

Aggregates are pure domain: no I/O, no transport. The TUI/CLI builds them
from artefacts (crate records, registry discovery) and renders their state;
domain events (:mod:`regimo_core.domain_events`) carry their transitions
onto the bus.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Dict, List, Optional

__all__ = [
    "VerifyStatus",
    "VerifyProvenance",
    "Transformation",
    "TransformationInvariantError",
]


class TransformationInvariantError(ValueError):
    """Raised when an operation would violate a Transformation invariant."""


class VerifyStatus(Enum):
    """Verify status of a transformation, derived from its provenance."""

    UNVERIFIED = "unverified"
    #: last round-trip crate: parity IDENTICAL (and re-execution matched)
    PARITY_IDENTICAL = "parity-identical"
    #: last round-trip crate: deviations recorded
    PARITY_DEVIATIONS = "parity-deviations"

    @classmethod
    def from_parity_verdict(cls, verdict: str) -> "VerifyStatus":
        """Map a crate parity verdict to the status (loud on unknown)."""
        mapping = {
            "IDENTICAL": cls.PARITY_IDENTICAL,
            "DEVIATIONS": cls.PARITY_DEVIATIONS,
        }
        try:
            return mapping[verdict]
        except KeyError:
            raise TransformationInvariantError(
                f"unknown parity verdict {verdict!r} "
                f"(expected one of {sorted(mapping)})") from None


@dataclass(frozen=True)
class VerifyProvenance:
    """One round-trip crate substantiating (or contradicting) the status."""

    crate: str                    # crate folder (or its id) — provenance pointer
    created_utc: str
    parity_verdict: str
    deviation_count: int = 0
    reproducible: Optional[bool] = None  # set by crate re-execution

    def to_dict(self) -> Dict[str, Any]:
        return dict(vars(self))

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "VerifyProvenance":
        return cls(**data)


@dataclass
class Transformation:
    """Aggregate root: one registry transformation + its verify history.

    Built from the registry (``key``, ``source``, ``target``, ``spec_ref``)
    and grown by :meth:`record_roundtrip` / :meth:`record_reexecution` — the
    verify status is always *derived* from the last provenance entry, never
    set directly.
    """

    key: str                                   # <source>__to__<target>
    source: str = ""
    target: str = ""
    spec_ref: str = ""                         # spec file (or registry ref)
    provenance: List[VerifyProvenance] = field(default_factory=list)

    def __post_init__(self) -> None:
        self._assert_key(self.key)

    # -- invariants -----------------------------------------------------------

    @staticmethod
    def _assert_key(key: str) -> None:
        source, sep, target = key.partition("__to__")
        if not sep or not source or not target:
            raise TransformationInvariantError(
                f"transformation key must match <source>__to__<target>: {key!r}")

    # -- growth: recording verifications ----------------------------------------

    def record_roundtrip(self, record: Dict[str, Any],
                         crate: str = "") -> VerifyProvenance:
        """Fold one round-trip crate record into the verify history.

        Loud invariant: the record's ``transformation.key`` must be THIS
        transformation's key — a crate of another transformation can never
        verify this one.
        """
        record_key = (record.get("transformation") or {}).get("key", "")
        if record_key and record_key != self.key:
            raise TransformationInvariantError(
                f"round-trip record is for {record_key!r}, "
                f"not for {self.key!r} — a crate can only verify its own "
                f"transformation")
        parity = record.get("evidence", {}).get("parity", {})
        verdict = parity.get("verdict", "")
        entry = VerifyProvenance(
            crate=crate or record.get("crate", ""),
            created_utc=record.get("created_utc", ""),
            parity_verdict=verdict,
            deviation_count=int(parity.get("deviation_count", 0)),
        )
        self.provenance.append(entry)
        return entry

    def record_reexecution(self, reproducible: bool) -> None:
        """Fold a crate re-execution verdict into the LAST provenance entry."""
        if not self.provenance:
            raise TransformationInvariantError(
                "record a round trip before recording a re-execution")
        self.provenance[-1] = replace(
            self.provenance[-1], reproducible=reproducible)

    # -- derived state ---------------------------------------------------------

    @property
    def status(self) -> VerifyStatus:
        """Derived from the LAST provenance entry (never set directly)."""
        if not self.provenance:
            return VerifyStatus.UNVERIFIED
        return VerifyStatus.from_parity_verdict(
            self.provenance[-1].parity_verdict)

    @property
    def last_provenance(self) -> Optional[VerifyProvenance]:
        return self.provenance[-1] if self.provenance else None

    def is_verified(self) -> bool:
        return self.status is VerifyStatus.PARITY_IDENTICAL

    # -- serialisation ---------------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "source": self.source,
            "target": self.target,
            "spec_ref": self.spec_ref,
            "status": self.status.value,
            "provenance": [p.to_dict() for p in self.provenance],
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Transformation":
        agg = cls(key=data["key"],
                  source=data.get("source", ""),
                  target=data.get("target", ""),
                  spec_ref=data.get("spec_ref", ""))
        agg.provenance = [VerifyProvenance.from_dict(p)
                          for p in data.get("provenance", [])]
        return agg
