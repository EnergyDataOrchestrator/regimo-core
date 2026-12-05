# Changelog

All notable changes to `regimo-core` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/); versioning: SemVer.

## [Unreleased]

### Added
- `edo.crate.v1` declared in the pub/sub registry (schema_id `ro-crate-1.1`): publish route `socket-ux → edo.crate.v1` and the socket-ux subscription close the last undeclared wire contract — round-trip crate broadcasts are now part of the communication model SSOT (CF1-012 pattern).

### Fixed
- Pyright diagnostics: `TransformFn` typed as `Callable[..., tuple[str, dict]]` in the sync engine, JSON loader filters non-dict entries, unused imports removed (`cli.py`, `notifications.py`, `registry.py`).

## [0.4.3] - 2026-12-04

### Added
- Reactive socket dispatch (Phase-3 socket framework): `Socket.handle(topic, payload)` dispatches an incoming bus event to the handler attached to the matching ingest map — loud on unregistered sockets, unknown ingest topics and handler-less subscriptions; handler exceptions propagate to the consuming loop. Handlers attach via `ingests(..., handler=...)` or the new `Socket.handles(topic, handler)` (must happen while the socket is still `declared`, so the registry snapshot stays consistent).
- Declarative `socket-sms` identity in the communication model (second socket, proves the registry generalises beyond regimo-core; routes follow with the SMS adapter work).

### Changed
- **BREAKING (wire contract):** bus `schema_id` `madmp-lightmodel` renamed to `madmp-edo` (DDD Phase 1 language alignment) — pub/sub registry topic `edo.dmp.v1`, notification registry, `MessageHeader` docstring; messages published with the old `schema_id` are no longer contract-matching.

## [0.4.2] - 2026-12-04

Content-neutral harmonisation release (REL-004 patch cut): aligns the repository on tag `v0.4.2`; no functional changes since v0.4.0.

## [0.2.0] - 2026-11-23

### Added
- `sync.round` heartbeat published on the `edo.sync.v1` topic after every sync round (including idle ones): created/updated/removed/skipped counts, skip reasons and duration — the basis for the UI's live sync/broadcast display (CF1-012).

### Fixed
- `regimo-core -h` printed an error instead of help (missing `context_settings`).

## [0.1.0] - 2026-11-23

First release — the CF1 sync engine.

### Added
- Kafka bus abstractions (client, ordered header contract `socket_id`/`ontology_uri`/`project_id`/`schema_id`/`timestamp`/`lineage`) with unit tests.
- Sync engine (`regimo-core sync`): lists RDMO projects (REST, token auth), pulls each project's maDMP from the export-plugin endpoint, digests content + curated SMS extras (SHA-256), transforms into the internal format and writes one Turtle artifact per project, replaces the Fuseki default graph from exactly the current artifacts, and publishes one semantic event per change on `edo.projects.v1`.
- Digest-stable state store: unchanged projects cost one project-list call + one maDMP call per project; vanished projects are removed together with their artifacts.
- maDMP → internal-format transform delegating to `fuseki-proto-tool[agnostic]` (linkml-map driven).
