# CrowdMap: Real-Time Crowdsourced Digital Mapping Platform

A fleet of vehicles reports what it sees on the road: road geometry, lanes, speed limits, potholes, closures, construction and obstacles. The platform does the following:
- validates and de-duplicates the reports
- correlates reports from different vehicles
- decides whether each report is a new feature, an update or noise
- maintains a versioned, auditable map with road connectivity
- pushes changes to subscribed vehicles, which reroute around closures within seconds

| Deliverable | Where |
|---|---|
| **System design.** Architecture, APIs, data model, event flow, processing pipeline, storage, consistency, failure handling, scaling, security, observability, implementation approach, assumptions and justifications, with diagrams. | [`docs/DESIGN.md`](docs/DESIGN.md) |
| **Working prototype.** The complete flow from one vehicle capturing an observation to another vehicle receiving and using the updated map, with 56 tests. | `crowdmap/`, `tests/` |

---

## Problem statement coverage

The detailed requirement → design section → code mapping is in [DESIGN.md §14](docs/DESIGN.md#14-requirements-traceability).

| Requirement | Design | Prototype (tested) |
|---|---|---|
| Road geometry and connectivity | §6.3, §6.3a | Polylines fused from 5+ vehicles; road graph with shared intersections; `GET /v1/graph`, `GET /v1/route` |
| Lane markings and lane-level information | §6.3a | `LANE_MARKING` polylines kept apart by `lane_index`; lane count and markings per road |
| Speed limits, signs, potholes, closures, construction, obstacles | §6.6 | One fusion policy per class (`policy.py`) |
| 1. Ingest from a large fleet | §2, §4.1, §9 | Batch upload API; tile-partitioned log |
| 2. Validate and process | §6.2 | Auth binding, schema, clock skew, lateness, service area, confidence, GPS-jump checks |
| 3. Duplicate, delayed, noisy, conflicting data | §6.4–6.8 | Idempotency keys; event-time decay and tombstones; trust and quorum; attribute voting |
| 4. Correlate across vehicles | §6.3–6.4 | Spatial, heading and lane association; distinct-vehicle quorum |
| 5. New, update or invalid | §6.7 | CREATE / UPDATE / RETIRE proposals; expired candidates marked INVALID |
| 6. Latest trusted map | §5, §7 | `features` table, PROVISIONAL vs CONFIRMED |
| 7. Propagate to subscribed vehicles | §3, §4.3 | WebSocket push per tile; the vehicle applies the delta and **reroutes** |
| 8. Temporary and permanent changes | §6.6, §6.9 | Half-life decay for temporary classes; strict quorum for permanent ones |
| 9. Retrieve a geographic region | §4.2 | `GET /v1/features?bbox`, tiles, graph |
| 10. History and audit | §5 | `feature_versions` (evidence, trace IDs, rule, reason); `as-of` time travel |
| Availability, fault tolerance, eventual consistency | §8 | Replay-safe processing, writer redelivery, restart recovery, gap repair |
| Scalability, latency, geospatial efficiency | §3, §7, §9 | Tile partitioning, provisional fast path, bbox and tile indexes |
| Accuracy and confidence | §6.4 | Log-odds confidence, trust learning, hysteresis |
| Security | §10 | Credentials bound to the vehicle; admin role for overrides |
| Intermittent connectivity | §8.2 | Vehicle outbox, lost-ack handling, late-data rules |
| Observability and traceability | §11 | `trace_id` carried into the audit trail; metrics, lag and latency endpoint |

---

## Quick start

Requires Python 3.9 or newer.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

python -m crowdmap.simulator      # scripted city scenario (see below)
pytest -q                         # 56 tests
```

### Run the API server

```bash
uvicorn crowdmap.api:create_app --factory --port 8000
# with TLS:   add --ssl-keyfile key.pem --ssl-certfile cert.pem
# or Docker:  docker build -t crowdmap . && docker run -p 8000:8000 crowdmap
```

```bash
TOKEN=$(python -m crowdmap.issue_token v1)          # credential bound to vehicle v1
NOW=$(date +%s)

# Vehicle v1 uploads a road-closure observation
curl -X POST localhost:8000/v1/observations:batch \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d "{\"observations\":[{\"vehicle_id\":\"v1\",\"seq_no\":1,\"event_time\":$NOW,
       \"lat\":37.7749,\"lon\":-122.418,\"type\":\"ROAD_CLOSURE\",\"confidence\":0.9}]}"

# Any vehicle queries a region
curl "localhost:8000/v1/features?bbox=-122.43,37.77,-122.41,37.78" -H "Authorization: Bearer $TOKEN"
```

Interactive API docs are served at `http://localhost:8000/docs`.

---

## The simulator scenario

`python -m crowdmap.simulator` builds a small road network from vehicle traces. It then runs one closure lifecycle, including the hard cases:

```
[t-40m]  5 mapping vehicles traced 4 roads -> graph: 4 intersections, 4 roads; main road lanes=2, lane markings=[('1', 'dashed')]
[setup]  v-sub subscribed to ['15/5241/12665']; route A->B = 240.0 m over 1 road(s)
[t+0m]   v1 reports closure -> v-sub sees: [('PROVISIONAL', 0.8123)]
         v-sub reroutes A->B = 540.0 m over 3 roads (avoids the possibly-closed main road)
[t+0.5m] v2 upload ack lost (None); retry ack -> duplicates=[1]
         closure now: CONFIRMED
[t+1m]   v3: accepted=[1] rejected=[(2, 'implausible_motion')] (5 km jump in 2 s)
[t+5m]   speed limit (5x'50', 1x'80'): {'value': '50'} CONFIRMED
[t+5m]   v7 offline, closure sighting buffered (outbox=1)
[t+10m]  obstacle provisional; [t+90m] tick -> [('RETIRE', 'OBSTACLE')] (not re-observed, decayed)
[t+93m]  3 vehicles pass without seeing it -> v-sub closures: []; route A->B back to 240.0 m
[t+100m] v7 back online, uploads 95-min-old sighting: accepted=[1]; stale_after_retire=1; closures on map: 0
[day+1]  4 vehicles read '30' -> {'value': '30'}
[day+1]  pothole candidate invalidated: 1; trust v3=0.50 vs v1=0.80
[audit]  closure history:
   v1 CREATE  PROVISIONAL evidence=1 obs  reason='provisional (safety fast-path)'
   v2 UPDATE  CONFIRMED   evidence=2 obs  reason='confirmed by 2 vehicles'
   v3 RETIRE  RETIRED     evidence=4 obs  reason='evidence below retire threshold'
[sync]   v-sub tile versions=[10] (server [10]), gap repairs=0
```

---

## How the prototype maps to the production design

The pipeline runs in one process. Each production component is replaced by a small module with **the same semantics**: partitioning, offsets, idempotency, single writer and versioning.

```
VehicleAgent ──upload──▶ Validator ──▶ obs log ──▶ FusionEngine ──▶ proposal log ──▶ MapStore.apply ──▶ SubscriptionHub ──▶ VehicleAgent
 (outbox)               (auth, dedup,  (keyed by   (associate,       (keyed by tile)    (one transaction:   (push deltas)      (apply delta,
                         skew, GPS)     tile)       evidence, decide)                    feature + version +                    gap repair,
                                                                                         tile version + outbox)                 reroute)
```

| Production | Prototype | File |
|---|---|---|
| Vehicle SDK: outbox, local map, gap repair, routing | `VehicleAgent` | [`crowdmap/vehicle.py`](crowdmap/vehicle.py) |
| mTLS + JWT bound to vehicle | HMAC bearer token bound to `vehicle_id` | [`crowdmap/auth.py`](crowdmap/auth.py) |
| Ingest + validation, Redis dedup | `Validator`, `LRUSet` | [`crowdmap/validation.py`](crowdmap/validation.py) |
| Kafka topics (partitioned by tile, offsets, replay) | `PartitionedLog` | [`crowdmap/bus.py`](crowdmap/bus.py) |
| Flink fusion job (keyed state, watermarks) | `FusionEngine` (points and polylines) | [`crowdmap/fusion.py`](crowdmap/fusion.py) |
| Versioned rule config | `POLICIES`, `RULE_VERSION` | [`crowdmap/policy.py`](crowdmap/policy.py) |
| PostgreSQL/PostGIS + transactional outbox | SQLite with the same schema | [`crowdmap/store.py`](crowdmap/store.py) |
| Tile builder road graph + routing engine | `build_graph`, `shortest_path` | [`crowdmap/roadgraph.py`](crowdmap/roadgraph.py) |
| MQTT tile topics | `SubscriptionHub` + WebSocket `/v1/subscribe` | [`crowdmap/distribution.py`](crowdmap/distribution.py), [`crowdmap/api.py`](crowdmap/api.py) |
| Stage wiring, metrics | `Pipeline` | [`crowdmap/pipeline.py`](crowdmap/pipeline.py) |
| Fleet simulator | Scripted scenario | [`crowdmap/simulator.py`](crowdmap/simulator.py) |

### Key mechanisms (where to look)

| Problem | Mechanism | Code |
|---|---|---|
| **Duplicate** uploads (lost ack, retries) | Idempotency key `(vehicle_id, seq_no)` at ingest, acked as `duplicates`. Second dedup in the processor. Unique `proposal_id` in the store. | `Validator.check`, `FusionEngine.process`, `MapStore.apply` |
| **Noisy** detections | Confidence floor. Trust-weighted log-odds. Quorum of distinct vehicles. One vote per vehicle per pass. Unconfirmed candidates expire as INVALID and cost trust. | `FusionEngine._positive`, `_decide`, `tick` |
| **Delayed** data | Event-time processing. Late evidence decayed by age. Tombstones stop old sightings from reopening retired features. Negatives older than the latest sighting are ignored. | `Track.add_evidence`, `_positive`, `_negative` |
| **Conflicting** attributes | Each vehicle's latest opinion inside a recency window. Change only with a 1.5× margin and a quorum. | `FusionEngine._resolve_attrs` |
| **Correlation** | Same type, within the gate radius, compatible heading and lane. Polylines compared in both directions. Searches neighbouring tiles too. | `FusionEngine._associate`, `_matches` |
| **Road geometry and connectivity** | Per-vertex weighted average of resampled polylines. Endpoints snapped into shared intersections. Closures attached to roads. | `FusionEngine._positive`, `roadgraph.build_graph` |
| **Lane-level information** | `lane_index` keeps lanes apart. Lane count and markings per road. | `FusionEngine._matches`, `roadgraph.build_graph` |
| **New / update / invalid** | Candidate → PROVISIONAL / CONFIRMED → UPDATE → RETIRED, or INVALID | `FusionEngine._decide`, `tick` |
| **Temporary vs permanent** | Per-class policy: half-life decay, provisional fast path, thresholds | `policy.py` |
| **History / audit** | Append-only `feature_versions` (evidence obs IDs, trace IDs, rule version, reason). `as_of` time travel. | `MapStore.history`, `MapStore.as_of` |
| **Consistency to vehicles** | Monotonic tile versions, `base_version` on every delta, client gap repair through `changes?since=` | `MapStore.apply`, `VehicleAgent.on_delta` |
| **Consuming the update** | The vehicle rebuilds the graph from its local map and reroutes. CLOSED roads are removed; POSSIBLY_CLOSED roads are penalised. | `VehicleAgent.route`, `roadgraph.shortest_path` |
| **Crash recovery** | Offsets committed after processing. Deterministic proposal IDs. Rebuild from the store on restart. | `PartitionedLog.consume`, `FusionEngine.bootstrap` |

---

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/observations:batch` | Upload observations (points, or polylines in `geometry`). The response lists `accepted`, `duplicates` and `rejected` (with a reason). |
| GET | `/v1/features?bbox=minLon,minLat,maxLon,maxLat&types=&min_confidence=&include_provisional=` | Region query |
| GET | `/v1/features/{id}` | Current state of a feature |
| GET | `/v1/features/{id}/history` | Audit trail: every version, with evidence, rule and reason |
| GET | `/v1/map/as-of?bbox=…&ts=…` | The map as it was at time `ts` |
| GET | `/v1/graph?bbox=…` | Road connectivity: intersections, roads (lanes, speed limit, lane markings, hazards, closure status), adjacency |
| GET | `/v1/route?bbox=…&from=lat,lon&to=lat,lon` | Shortest passable route, avoiding closures |
| GET | `/v1/tiles/{z}/{x}/{y}` | Tile snapshot plus version |
| GET | `/v1/tiles/{z}/{x}/{y}/changes?since=V` | Ordered deltas after version V |
| GET | `/v1/tiles?bbox=…` | Tile IDs and versions covering a region |
| WS | `/v1/subscribe?token=…` | Send `{"type":"subscribe","tiles":{"15/x/y": localVersion}}`. Receive catch-up deltas, then live deltas. |
| POST | `/v1/admin/features/{id}/override` | Operator correction (admin only, audited) |
| GET | `/v1/admin/metrics`, `/v1/admin/dlq` | Counters, lag, latency, vehicle trust; rejected observations |

---

## Tests

```
tests/test_fusion.py          correlation, provisional/confirm, quorum, opposite-facing signs,
                              conflicting attributes, sign change, negative evidence, decay,
                              invalid candidates and trust, late data, reopen/re-close
tests/test_geometry.py        polyline fusion across vehicles and directions, 5-vehicle quorum,
                              parallel roads, shared intersections, closure → CLOSED edge and
                              reroute, no-route, one-way, speed limit and lane markings on roads,
                              lanes kept apart, graph/route API
tests/test_ingest.py          dedup, vehicle impersonation, clock skew, lateness, confidence,
                              GPS jumps, service area, full-log replay idempotency,
                              writer failure + redelivery, restart recovery
tests/test_store_and_sync.py  tile version chain, audit history, time travel, bbox filters,
                              subscriber gap repair, offline outbox + lost ack, priority upload,
                              admin override, full simulator scenario
tests/test_api.py             auth, schema validation, upload→query→history→tiles,
                              admin role, WebSocket catch-up and live push
```

---

## Assumptions and simplifications

* Perception runs on the vehicle. The backend receives structured observations, not video. Road and lane geometry arrive as polylines the vehicle has already derived from its trajectory and cameras.
* Timestamps are epoch seconds from GNSS-disciplined vehicle clocks.
* Single process: logs, fusion state and dedup sets live in memory. The map store is SQLite with WAL. [DESIGN.md](docs/DESIGN.md) explains how each one maps to Kafka, Flink, Redis and PostGIS, and how they scale horizontally by tile.
* Authentication is a shared-secret HMAC token, standing in for mTLS with per-vehicle certificates. The secret comes from `CROWDMAP_SECRET`. Transport encryption comes from running uvicorn with TLS, or from the gateway in production.
* The road graph is derived on request from fused features. In production the tile builder materialises it per tile.

## Next steps toward production

1. Replace `PartitionedLog` with Kafka and port `FusionEngine` to a Flink `KeyedProcessFunction` keyed by tile. Its state is already plain per-key data.
2. Move `MapStore` to PostGIS (GiST index, `ST_DWithin`, `GEOGRAPHY(LINESTRING)`), with Debezium CDC on `tile_changes`.
3. HMM map-matching of raw GPS traces against the base map, and junction-level lane connectivity.
4. MQTT distribution, signed tile snapshots and deltas, and CDN tile serving.
5. OpenTelemetry export (trace IDs are already carried into the audit trail), plus SLO dashboards.
