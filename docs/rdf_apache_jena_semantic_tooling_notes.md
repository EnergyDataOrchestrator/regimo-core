# RDF, Apache Jena & Semantic Tooling Notes

This document summarizes the semantic web, RDF, Apache Jena, SHACL, and editor tooling topics covered in our discussion.

---

## 1. Architecture & Triplestore Selection (Prototyping vs. Production)

### Critique of Multi-Engine Prototyping
Starting a prototype in **Neo4j** or **Fluree** before migrating to **Apache Jena (Fuseki / TDB2)** introduces avoidable architectural and migration risks:

* **Neo4j (Labelled Property Graph vs. RDF):**
  * Moving from Neo4j to Jena requires translating property-graph constructs (nodes, labels, relationship properties, Cypher) into IRIs, ontologies (`PROV-O`), RDF 1.2 triple terms/reifiers, SHACL shapes, and SPARQL.
  * Only recommended if you have a dedicated property-graph or graph-analytics requirement separate from your RDF/ontology stack.
* **Fluree:**
  * Introduces ledger/commit semantics and multi-paradigm overhead (SPARQL, openCypher, GraphQL, JSON-LD) that you do not need if Jena TDB2 is your target store.
  * Smaller ecosystem and potential edge-case differences when validating RDF 1.2 / SHACL behavior before cutover.
* **Oxigraph:**
  * Lightweight, fast Rust-based triplestore suitable for quick local checks of RDF models and SPARQL queries.
  * Requires verifying alignment on exact RDF 1.2 / SPARQL-star reification syntax and does not replicate Jena Fuseki's SHACL tooling or concurrency profile.
* **Why Prototype Directly on Apache Jena Fuseki + TDB2:**
  * De-risks the production engine from day one.
  * Allows early benchmarking of TDB2's copy-on-write MVCC concurrency model (multiple concurrent readers alongside serialized/queued writers—"writer pays").
  * Validates `PROV-O` modeling, nested reifiers (`statement -> confidence -> metadata`), and SHACL validation performance against your actual target engine.

---

## 2. Minimal Local Setup: Apache Jena Fuseki + TDB2 + SHACL

### Directory Layout
```text
fuseki-proto/
├── docker-compose.yml
├── config/
│   └── projects-ds.ttl
└── shapes/
    └── project-claim-shapes.ttl
```

### Fuseki Assembler Configuration (`config/projects-ds.ttl`)
Wires up **TDB2** storage and exposes SPARQL query, update, Graph Store Protocol (GSP), and **`fuseki:shacl`** endpoints:

```turtle
PREFIX :       <http://example.org/config#>
PREFIX fuseki: <http://jena.apache.org/fuseki#>
PREFIX rdf:    <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX rdfs:   <http://www.w3.org/2000/01/rdf-schema#>
PREFIX tdb2:   <http://jena.apache.org/fuseki/tdb2#>
PREFIX ja:     <http://jena.hpl.hp.com/2005/11/Assembler#>

<#service_projects> a fuseki:Service ;
    rdfs:label "Scientific Projects TDB2 Service" ;
    fuseki:name "projects" ;
    fuseki:endpoint [ fuseki:operation fuseki:query ;  fuseki:name "sparql" ] ;
    fuseki:endpoint [ fuseki:operation fuseki:query ;  fuseki:name "query" ] ;
    fuseki:endpoint [ fuseki:operation fuseki:update ; fuseki:name "update" ] ;
    fuseki:endpoint [ fuseki:operation fuseki:gsp-rw ; fuseki:name "data" ] ;
    fuseki:endpoint [ fuseki:operation fuseki:shacl ;  fuseki:name "shacl" ] ;
    fuseki:dataset <#dataset_tdb2> .

<#dataset_tdb2> a tdb2:DatasetTDB2 ;
    tdb2:location "/fuseki/databases/projects-tdb2" ;
    # Optional timeout guard (in milliseconds) to protect dashboards from runaway queries:
    ja:context [ ja:cxtName "arq:queryTimeout" ; ja:cxtValue "5000" ] .
```

### Starter SHACL Shapes (`shapes/project-claim-shapes.ttl`)
Validates `ex:ProjectClaim` reifier nodes for `prov:wasDerivedFrom` provenance and bounded `ex:confidenceDegree` decimals:

```turtle
@prefix sh:   <http://www.w3.org/ns/shacl#> .
@prefix ex:   <http://example.org/science/> .
@prefix prov: <http://www.w3.org/ns/prov#> .
@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .

ex:ProjectClaimShape a sh:NodeShape ;
    sh:targetClass ex:ProjectClaim ;
    sh:property [
        sh:path prov:wasDerivedFrom ;
        sh:minCount 1 ;
        sh:nodeKind sh:IRI ;
        sh:message "Each ProjectClaim must reference at least one provenance source IRI via prov:wasDerivedFrom." ;
    ] ;
    sh:property [
        sh:path ex:confidenceDegree ;
        sh:minCount 1 ;
        sh:maxCount 1 ;
        sh:datatype xsd:decimal ;
        sh:minInclusive "0.0"^^xsd:decimal ;
        sh:maxInclusive "1.0"^^xsd:decimal ;
        sh:message "ex:confidenceDegree must be a single decimal between 0.0 and 1.0." ;
    ] .
```

### Docker Compose (`docker-compose.yml`)
```yaml
services:
  fuseki:
    image: conceptkernel/jena-fuseki:latest
    container_name: jena-fuseki-proto
    ports:
      - "3030:3030"
    environment:
      - JAVA_OPTIONS=-Xmx4g -Xms2g
    volumes:
      - ./tdb2-data:/fuseki/databases
      - ./config:/fuseki/configuration
      - ./shapes:/shapes:ro
    restart: unless-stopped
```

### Validation, Ingestion & Concurrency Testing Workflow

1. **Upload SHACL Shapes into a Dedicated Shapes Graph:**
   ```bash
   curl -X PUT "http://localhost:3030/projects/data?graph=http://example.org/shapes/projects" \
     -H "Content-Type: text/turtle" \
     --data-binary @shapes/project-claim-shapes.ttl
   ```

2. **Validate Candidate RDF Payloads via `/projects/shacl` Before Committing:**
   ```bash
   curl -X POST "http://localhost:3030/projects/shacl?graph=default" \
     -H "Content-Type: text/turtle" \
     --data-binary @- << 'EOF'
   @prefix ex:   <http://example.org/science/> .
   @prefix prov: <http://www.w3.org/ns/prov#> .
   @prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .

   :claim_101 a ex:ProjectClaim ;
       prov:wasDerivedFrom :exp_run_08 ;
       ex:confidenceDegree "0.92"^^xsd:decimal .

   :proj_9 ex:hasStatus "Active" ~:claim_101 .
   EOF
   ```

3. **Simulate Concurrent Pipeline Writes & Dashboard Reads:**
   ```bash
   # Terminal 1: simulated pipeline writer loop
   for i in $(seq 1 20); do
     curl -s -X POST "http://localhost:3030/projects/update" \
       -H "Content-Type: application/sparql-update" \
       --data "PREFIX ex: <http://example.org/science/>
               PREFIX prov: <http://www.w3.org/ns/prov#>
               PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
               INSERT DATA {
                 ex:claim_$i a ex:ProjectClaim ;
                   prov:wasDerivedFrom ex:batch_$i ;
                   ex:confidenceDegree \"0.85\"^^xsd:decimal .
                 ex:proj_9 ex:hasHeartbeat \"$i\" ~:claim_$i .
               }" > /dev/null
   done

   # Terminal 2: simulated dashboard reader loop
   for i in $(seq 1 30); do
     curl -s -X POST "http://localhost:3030/projects/query" \
       -H "Accept: application/sparql-results+json" \
       -H "Content-Type: application/sparql-query" \
       --data "PREFIX ex: <http://example.org/science/>
               SELECT ?proj ?pred ?val ?conf ?src WHERE {
                 ?proj ?pred ?val ~?claim .
                 ?claim ex:confidenceDegree ?conf ;
                        prov:wasDerivedFrom ?src .
               } LIMIT 20" | head -c 240
     echo ""
   done
   ```

### Key Operational Practices for TDB2
* **Batch small pipeline updates:** Group triples per ingestion window rather than sending many tiny `INSERT DATA` transactions to minimize TDB2 transaction overhead.
* **Separate staging vs. published named graphs:** Keeps dashboard queries reading consistent published snapshots while pipelines validate and stage updates.

---

## 3. Editor Tooling: Working with RDF in Zed

### Installing the Turtle Extension
1. Open the Zed Command Palette (`Cmd+Shift+P` / `Ctrl+Shift+P`) and run **`zed: extensions`**.
2. Search for **`Turtle`** (`turtle` by Cédric Delalande, `MoskitoHero/zed-turtle`) and install it.
3. Provides Tree-sitter syntax highlighting, document outline/symbols, and basic LSP wiring for `.ttl` files.
4. **Limitation:** Zed does not natively render visual node-and-edge graph diagrams inside buffers; pair Zed with tools like **yEd**, **Protégé**, **GraphDB Workbench**, or **Neo4j** when visual graph exploration is required.

### Adding SHACL & Syntax Validation Tasks (`.zed/tasks.json`)
```json
[
  {
    "label": "Validate TTL against Project SHACL Shapes",
    "command": "pyshacl",
    "args": [
      "-s",
      "shapes/project-claim-shapes.ttl",
      "-m",
      "$ZED_FILE"
    ],
    "use_new_terminal": false,
    "allow_concurrent_runs": false
  },
  {
    "label": "Check TTL Syntax & Triples (Fuseki SHACL)",
    "command": "curl",
    "args": [
      "-fsS",
      "-X",
      "POST",
      "http://localhost:3030/projects/shacl?graph=default",
      "-H",
      "Content-Type: text/turtle",
      "--data-binary",
      "@$ZED_FILE"
    ],
    "use_new_terminal": false
  }
]
```

### Recommended Zed Settings for Turtle (`settings.json`)
```json
{
  "file_types": {
    "Turtle": ["ttl"]
  },
  "tab_size": 2,
  "soft_wrap": "editor_width"
}
```