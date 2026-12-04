"""Tests for the core-domain aggregates (Phase 3)."""

from __future__ import annotations

import pytest

from regimo_core.domain import (
    Transformation,
    TransformationInvariantError,
    VerifyProvenance,
    VerifyStatus,
)


def record(verdict="IDENTICAL", deviations=0, key="answers__to__madmp"):
    return {
        "created_utc": "2026-12-04T12:00:00Z",
        "transformation": {"key": key},
        "evidence": {"parity": {"verdict": verdict,
                                "deviation_count": deviations}},
    }


# -- construction invariants ---------------------------------------------------

def test_key_convention_is_enforced() -> None:
    with pytest.raises(TransformationInvariantError, match="__to__"):
        Transformation(key="answers_to_madmp")
    with pytest.raises(TransformationInvariantError, match="__to__"):
        Transformation(key="__to__madmp")
    Transformation(key="answers__to__madmp")  # OK


def test_fresh_aggregate_is_unverified() -> None:
    agg = Transformation(key="answers__to__madmp")
    assert agg.status is VerifyStatus.UNVERIFIED
    assert agg.last_provenance is None
    assert not agg.is_verified()


# -- recording round trips -------------------------------------------------------

def test_record_roundtrip_derives_status() -> None:
    agg = Transformation(key="answers__to__madmp")
    agg.record_roundtrip(record(), crate="20261204-120000-answers__to__madmp")
    assert agg.status is VerifyStatus.PARITY_IDENTICAL
    assert agg.is_verified()
    entry = agg.last_provenance
    assert entry.crate == "20261204-120000-answers__to__madmp"
    assert entry.created_utc == "2026-12-04T12:00:00Z"


def test_record_roundtrip_of_other_transformation_is_loud() -> None:
    agg = Transformation(key="answers__to__madmp")
    with pytest.raises(TransformationInvariantError,
                       match="can only verify its own"):
        agg.record_roundtrip(record(key="sms__to__regimo"))


def test_deviations_flip_the_status() -> None:
    agg = Transformation(key="answers__to__madmp")
    agg.record_roundtrip(record(verdict="DEVIATIONS", deviations=3))
    assert agg.status is VerifyStatus.PARITY_DEVIATIONS
    assert agg.last_provenance.deviation_count == 3
    assert not agg.is_verified()


def test_latest_provenance_wins() -> None:
    agg = Transformation(key="answers__to__madmp")
    agg.record_roundtrip(record(verdict="DEVIATIONS", deviations=3))
    agg.record_roundtrip(record(verdict="IDENTICAL"))
    assert agg.status is VerifyStatus.PARITY_IDENTICAL
    assert len(agg.provenance) == 2


# -- re-execution ------------------------------------------------------------------

def test_reexecution_folds_into_last_entry() -> None:
    agg = Transformation(key="answers__to__madmp")
    agg.record_roundtrip(record())
    agg.record_reexecution(True)
    assert agg.last_provenance.reproducible is True


def test_reexecution_without_roundtrip_is_loud() -> None:
    agg = Transformation(key="answers__to__madmp")
    with pytest.raises(TransformationInvariantError,
                       match="before recording a re-execution"):
        agg.record_reexecution(True)


# -- verdict mapping ---------------------------------------------------------------

def test_unknown_parity_verdict_is_loud() -> None:
    with pytest.raises(TransformationInvariantError, match="unknown parity"):
        VerifyStatus.from_parity_verdict("MAYBE")


# -- serialisation ------------------------------------------------------------------

def test_to_dict_from_dict_roundtrip() -> None:
    agg = Transformation(key="a__to__b", source="a", target="b",
                         spec_ref="map.linkml-map.yaml")
    agg.record_roundtrip(record(key="a__to__b"), crate="crate-1")
    agg.record_reexecution(False)
    restored = Transformation.from_dict(agg.to_dict())
    assert restored.to_dict() == agg.to_dict()
    assert restored.status is VerifyStatus.PARITY_IDENTICAL
    assert restored.last_provenance.reproducible is False


def test_provenance_value_object_serialisation() -> None:
    entry = VerifyProvenance(crate="c", created_utc="t",
                             parity_verdict="IDENTICAL")
    assert VerifyProvenance.from_dict(entry.to_dict()) == entry
