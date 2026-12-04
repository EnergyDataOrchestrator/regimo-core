# REGIMO — Resource Energy Graph Interlinked Metadata Ontology

*A Persistent-Identifier (PID) Graph Schema and Ontological Metadata Architecture for Energy Research Artefacts*

---

## 1. Purpose & Architectural Overview

This document defines **REGIMO** (**R**esource **E**nergy **G**raph **I**nterlinked **M**etadata **O**ntology), a **Persistent Identifier (PID) Graph Schema** and ontological metadata architecture for storing, linking, and querying metadata of research artefacts in the energy domain (e.g., energy system simulations, grid telemetry, battery/material testing, geothermal/subsurface studies, software models, and controlled vocabularies).

The design follows the **FAIR principles**, aligns with **DataCite Metadata Schema 4.5+**, **W3C PROV-O** (Provenance Ontology), **DCAT-AP**, and **HMC / NFDI4Energy** best practices, and relies exclusively on resolvable, globally unique PIDs to connect entities across distributed repositories.

---

## 2. Core Entity Types & PID Schemes

| Node Label | Description | Primary PID Scheme | Example URI / Pattern |
| :--- | :--- | :--- | :--- |
| `ResearchActivity` | Grant, consortium project, measurement campaign, or work package | **RAiD** (or Grant DOI) | `https://raid.org/10.25.1/abc123` |
| `Dataset` | Raw telemetry, simulation outputs, scenario inputs, benchmark datasets | **DOI** (DataCite) / **Handle** | `https://doi.org/10.5281/zenodo.1234567` |
| `Software` | Energy system models, orchestrators, solvers, ETL pipelines | **DOI** (versioned) / **SWHID** | `https://doi.org/10.5281/zenodo.7654321` |
| `Instrument` | Test benches, sensors, smart meters, weather stations, battery cyclers | **PIDINST** (DataCite DOI / ePIC) | `https://doi.org/10.xxxx/pidinst.001` |
| `PhysicalSample` | Battery cells, electrodes, catalyst batches, rock/reservoir cores | **IGSN ID** (DataCite) | `https://doi.org/10.58052/IGSN1234` |
| `VocabularyTerm` | Controlled terms, units, energy carriers, technology classifications | **PURL / IRI** (HMC PIDA / w3id) | `https://purls.helmholtz-metadaten.de/edo/Carrier` |
| `Publication` | Peer-reviewed articles, technical reports, deliverables | **DOI** (Crossref / DataCite) | `https://doi.org/10.1016/j.energy.2026.01.001` |
| `Person` | Principal investigators, modelers, lab engineers, data stewards | **ORCID iD** | `https://orcid.org/0000-0002-1825-0097` |
| `Organization` | Research centres, universities, grid operators, funding agencies | **ROR** | `https://ror.org/04t3en479` |

---

## 3. Graph Topology & PID Relationships

### 3.1 Conceptual Graph Diagram (Mermaid)

```mermaid
graph TD
    RA[ResearchActivity<br/>PID: RAiD]
    ORG[Organization<br/>PID: ROR]
    PER[Person<br/>PID: ORCID]
    
    DS_RAW[Dataset: Raw / Input<br/>PID: DOI / Handle]
    DS_OUT[Dataset: Processed / Scenario<br/>PID: DOI]
    SW[Software / Model<br/>PID: DOI / SWHID]
    INST[Instrument / Test Bench<br/>PID: PIDINST]
    SAMP[PhysicalSample<br/>PID: IGSN]
    VOC[VocabularyTerm / Schema<br/>PID: HMC PIDA PURL]
    PUB[Publication / Report<br/>PID: DOI]

    %% Governance & Attribution
    RA -->|fundedBy / administeredBy| ORG
    PER -->|affiliatedWith| ORG
    PER -->|contributedTo / created| DS_RAW
    PER -->|contributedTo / created| DS_OUT
    PER -->|authored| SW
    PER -->|authored| PUB

    %% Activity Context
    DS_RAW -->|generatedIn| RA
    DS_OUT -->|generatedIn| RA
    SW -->|developedIn| RA
    PUB -->|outputsOf| RA

    %% Experimental & Measurement Provenance
    DS_RAW -->|collectedBy| INST
    INST -->|operatedBy| ORG
    DS_RAW -->|measures| SAMP
    SAMP -->|sampledFrom / hostedBy| ORG

    %% Computational Provenance
    DS_OUT -->|isDerivedFrom| DS_RAW
    DS_OUT -->|isGeneratedBy| SW
    SW -->|usesInput| DS_RAW
    SW -->|isVersionOf| SW

    %% Semantic & Metadata Annotation
    DS_RAW -->|conformsTo / annotatedWith| VOC
    DS_OUT -->|conformsTo / annotatedWith| VOC
    INST -->|hasInstrumentType| VOC
    SAMP -->|hasMaterialType| VOC

    %% Dissemination & Citation
    PUB -->|cites / supplements| DS_OUT
    PUB -->|cites| SW
    DS_OUT -->|isNewVersionOf| DS_OUT
```

---

## 4. Relationship Semantics & Standard Mappings

To ensure interoperability between property graphs (e.g., Neo4j), RDF triple stores, and DataCite XML/JSON-LD records, every edge in the REGIMO graph maps cleanly to **DataCite `relationType`**, **W3C PROV-O**, and **Schema.org**:

| Source Node | Edge Label | Target Node | DataCite `relationType` | PROV-O / Standard Equivalent |
| :--- | :--- | :--- | :--- | :--- |
| `Dataset` | `isDerivedFrom` | `Dataset` | `IsDerivedFrom` | `prov:wasDerivedFrom` |
| `Dataset` | `isGeneratedBy` | `Software` | `IsCompiledBy` / `IsDerivedFrom` | `prov:wasGeneratedBy` |
| `Dataset` | `collectedBy` | `Instrument` | `IsCollectedBy` | `sosa:madeBySensor` / `prov:wasGeneratedBy` |
| `Dataset` | `measures` | `PhysicalSample` | `References` | `sosa:hasFeatureOfInterest` |
| `Dataset` | `generatedIn` | `ResearchActivity` | `IsPartOf` | `prov:wasGeneratedBy` |
| `Dataset` / `Software` | `isNewVersionOf` | `Dataset` / `Software` | `IsNewVersionOf` | `dcterms:isVersionOf` / `pav:previousVersion` |
| `Dataset` / `Instrument` | `annotatedWith` | `VocabularyTerm` | `ConformsTo` / `Describes` | `dcterms:conformsTo` / `dcat:theme` |
| `Publication` | `cites` | `Dataset` / `Software` | `Cites` / `IsSupplementedBy` | `cito:cites` |
| `Person` | `created` / `contributedTo` | `Dataset` / `Software` | `Creator` / `Contributor` | `prov:wasAttributedTo` / `dcterms:creator` |
| `Person` | `affiliatedWith` | `Organization` | `affiliationIdentifier` | `schema:affiliation` / `org:memberOf` |
| `ResearchActivity` | `fundedBy` | `Organization` | `funderIdentifier` | `schema:funder` / `frapo:isFundedBy` |

---

## 5. Node Property Specifications (Metadata Payload)

While the PIDs serve as primary keys and resolve externally, the local metadata store caches essential indexing attributes for fast discovery and graph traversal:

### 5.1 `Dataset` Node
* `pid` (string, PK): Canonical URI (e.g., `https://doi.org/10.5281/zenodo.1234567`)
* `pidType` (enum): `DOI` | `Handle` | `ARK`
* `title` (string): Descriptive dataset title
* `version` (string): Semantic version or timestamp snapshot
* `publicationYear` (integer): Year of release
* `license` (string, URI): SPDX license URI (e.g., `https://spdx.org/licenses/CC-BY-4.0.html`)
* `temporalCoverage` (object): `{ start: ISO8601, end: ISO8601, resolution: "PT15M" }`
* `spatialCoverage` (object): GeoJSON bounding box or NUTS region code
* `mediaType` (array): e.g., `["application/x-netcdf", "text/csv", "application/parquet"]`

### 5.2 `Software` Node
* `pid` (string, PK): Versioned release DOI or SWHID
* `conceptPid` (string): Concept DOI grouping all versions of the software
* `name` (string): Software or model name (e.g., `Energy Data Orchestrator`)
* `version` (string): Semantic version (e.g., `v2.1.0`)
* `repositoryUrl` (string, URI): Source code repository URL
* `programmingLanguage` (array): e.g., `["Python", "Julia"]`

### 5.3 `Instrument` Node (`PIDINST`)
* `pid` (string, PK): Instrument PID URI
* `name` (string): Instrument designation
* `manufacturer` (string): Manufacturer name or ROR
* `model` (string): Hardware model identifier
* `serialNumber` (string): Physical serial number
* `measuredVariables` (array of URIs): Links to `VocabularyTerm` PIDs (e.g., active power, cell voltage, ambient irradiance)

### 5.4 `VocabularyTerm` Node
* `pid` (string, PK): Persistent IRI (e.g., `https://purls.helmholtz-metadaten.de/edo/<term>`)
* `schemePid` (string): Base vocabulary PURL (e.g., `https://purls.helmholtz-metadaten.de/edo`)
* `prefLabel` (string): Preferred human-readable label
* `notation` (string): Short code or symbol (e.g., unit symbol `MWh`)
* `exactMatch` (array of URIs): Cross-walks to external ontologies (e.g., OEO, QUDT, IEC CIM)

---

## 6. Storage & Implementation Recommendations

1. **Dual-Representation Persistence (JSON-LD + Graph Index):**
   * Store canonical artefact records as **JSON-LD** documents using `@context` mappings to Schema.org, DataCite, and PROV-O.
   * Project the JSON-LD `@id` nodes and typed edges into a **Labeled Property Graph** (e.g., Neo4j / Memgraph) or an **RDF Triple Store** (e.g., Oxigraph / Apache Jena Fuseki) to support multi-hop provenance queries (e.g., *"Find all datasets used to calibrate scenarios in Publication X that relied on Instrument Y"*).
2. **Concept vs. Version PID Separation:**
   * Always maintain distinct PIDs for **specific immutable versions** (used in computational provenance edges like `isGeneratedBy` and `isDerivedFrom`) and **concept PIDs** (used for high-level discovery and citation aggregation).
3. **Automated PID Resolution & Validation:**
   * Implement a background ingestion validator that verifies HTTP `200`/`303` resolution of referenced external PIDs (`ORCID`, `ROR`, `RAiD`, `PIDINST`, `IGSN`, `PIDA PURLs`) and caches their canonical labels locally to prevent link rot and reduce query latency.
4. **Dynamic & Streaming Data Handling:**
   * For high-frequency energy telemetry (e.g., SCADA or smart-meter streams), assign a **Handle** or **PIDINST** to the live stream/sensor and mint **DOIs** for versioned, immutable data slices (e.g., monthly/annual benchmark releases or simulation input snapshots).