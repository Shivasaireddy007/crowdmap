# CrowdMap: Real-Time Crowdsourced Digital Mapping Platform

A fleet of vehicles reports road observations: closures, obstacles, potholes, speed limits, lane markings and so on. The platform validates, de-duplicates and correlates those reports. It decides whether each report is a new feature, an update or noise. It then maintains a versioned, auditable map and pushes changes to subscribed vehicles within seconds.

This repository has two parts:

| Deliverable | Where |
|---|---|
| **System design.** Architecture, APIs, data model, event flow, processing pipeline, storage, consistency, failure handling, scaling, security, observability, and implementation approach, with diagrams. | [`docs/DESIGN.md`](docs/DESIGN.md) |
| **Working prototype.** The full flow from a vehicle's capture to another vehicle consuming the update, with 45 tests. | `crowdmap/`, `tests/` |

---

## Quick start

Requires Python 3.9 or newer.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

python -m crowdmap.simulator      # scripted city scenario (see below)
pytest -q                         # 45 tests
```

### Run the API server

```bash
uvicorn crowdmap.api:create_app --factory --port 8000
# or: docker build -t crowdmap . && docker run -p 8000:8000 crowdmap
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

`python -m crowdmap.simulator` replays one closure lifecycle plus the hard cases:

```
[t+0m]   v1 reports closure -> v-sub sees: [('PROVISIONAL', 0.8123)]
[t+0.5m] v2 upload ack lost (None); retry ack -> duplicates=[1]
         closure now: CONFIRMED
[t+1m]   v3: accepted=[1] rejected=[(2, 'implausible_motion')] (5 km jump in 2 s)
[t+5m]   speed limit (5x'50', 1x'80'): {'value': '50'} CONFIRMED
[t+5m]   v7 offline, closure sighting buffered (outbox=1)
[t+10m]  obstacle provisional; [t+90m] tick -> [('RETIRE', 'OBSTACLE')] (not re-observed, decayed)
[t+93m]  3 vehicles pass without seeing it -> v-sub closures: []
[t+100m] v7 back online, uploads 95-min-old sighting: accepted=[1]; stale_after_retire=1; closures on map: 0
[day+1]  4 vehicles read '30' -> {'value': '30'}
[day+1]  pothole candidate invalidated: 1; trust v3=0.50 vs v1=0.80
[audit]  closure history:
   v1 CREATE  PROVISIONAL evidence=1 obs  reason='provisional (safety fast-path)'
   v2 UPDATE  CONFIRMED   evidence=2 obs  reason='confirmed by 2 vehicles'
   v3 RETIRE  RETIRED     evidence=4 obs  reason='evidence below retire threshold'
[as-of t+30m] [('SPEED_LIMIT', 'CONFIRMED'), ('OBSTACLE', 'PROVISIONAL'), ('ROAD_CLOSURE', 'CONFIRMED')]
[sync]   v-sub tile version=5 (server 5), gap repairs=0
```

---

## How the prototype maps to the production design

The pipeline runs in one process. Each production component is replaced by a small module with **the same semantics**: partitioning, offsets, idempotency, single writer and versioning.

```
VehicleAgent ──upload──▶ Validator ──▶ obs log ──▶ FusionEngine ──▶ proposal log ──▶ MapStore.apply ──▶ SubscriptionHub ──▶ VehicleAgent
 (outbox)               (auth, dedup,  (keyed by   (associate,       (keyed by tile)    (one transaction:   (push deltas)      (apply / gap repair)
                         skew, GPS)     tile)       evidence, decide)                    feature + version +
                                                                                         tile version + outbox)
```

| Production | Prototype | File |
|---|---|---|
| Vehicle SDK: outbox, local map, gap repair | `VehicleAgent` | [`crowdmap/vehicle.py`](crowdmap/vehicle.py) |
| mTLS + JWT bound to vehicle | HMAC bearer token bound to `vehicle_id` | [`crowdmap/auth.py`](crowdmap/auth.py) |
| Ingest + validation, Redis dedup | `Validator`, `LRUSet` | [`crowdmap/validation.py`](crowdmap/validation.py) |
| Kafka topics (partitioned by tile, offsets, replay) | `PartitionedLog` | [`crowdmap/bus.py`](crowdmap/bus.py) |
| Flink fusion job (keyed state, watermarks) | `FusionEngine` | [`crowdmap/fusion.py`](crowdmap/fusion.py) |
| Versioned rule config | `POLICIES`, `RULE_VERSION` | [`crowdmap/policy.py`](crowdmap/policy.py) |
| PostgreSQL/PostGIS + transactional outbox | SQLite with the same schema | [`crowdmap/store.py`](crowdmap/store.py) |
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
| **Correlation** | Same type, within the gate radius, compatible heading and lane. Searches neighbouring tiles too. | `FusionEngine._associate` |
| **New / update / invalid** | Candidate → PROVISIONAL / CONFIRMED → UPDATE → RETIRED, or INVALID | `FusionEngine._decide`, `tick` |
| **Temporary vs permanent** | Per-class policy: half-life decay, provisional fast path, thresholds | `policy.py` |
| **History / audit** | Append-only `feature_versions` (evidence obs IDs, trace IDs, rule version, reason). `as_of` time travel. | `MapStore.history`, `MapStore.as_of` |
| **Consistency to vehicles** | Monotonic tile versions, `base_version` on every delta, client gap repair through `changes?since=` | `MapStore.apply`, `VehicleAgent.on_delta` |
| **Crash recovery** | Offsets committed after processing. Deterministic proposal IDs. Rebuild from the store on restart. | `PartitionedLog.consume`, `FusionEngine.bootstrap` |

---

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/observations:batch` | Upload observations. The response lists `accepted`, `duplicates` and `rejected` (with a reason). |
| GET | `/v1/features?bbox=minLon,minLat,maxLon,maxLat&types=&min_confidence=&include_provisional=` | Region query |
| GET | `/v1/features/{id}` | Current state of a feature |
| GET | `/v1/features/{id}/history` | Audit trail: every version, with evidence, rule and reason |
| GET | `/v1/map/as-of?bbox=…&ts=…` | The map as it was at time `ts` |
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

* Perception runs on the vehicle. The backend receives structured observations, not video.
* Features are modelled as points with an optional heading and lane index. Lane geometry and road geometry would be polylines, associated by Fréchet/Hausdorff distance after map-matching to road-graph edges (see the design document, §6.3).
* Timestamps are epoch seconds from GNSS-disciplined vehicle clocks.
* Single process: logs, fusion state and dedup sets live in memory. The map store is SQLite with WAL. The design document explains how each one maps to Kafka, Flink, Redis and PostGIS, and how they scale horizontally by tile.
* Authentication is a shared-secret HMAC token, standing in for mTLS with per-vehicle certificates. The secret comes from `CROWDMAP_SECRET`.

## Next steps toward production

1. Replace `PartitionedLog` with Kafka and port `FusionEngine` to a Flink `KeyedProcessFunction` keyed by tile. Its state is already plain per-key data.
2. Move `MapStore` to PostGIS (GiST index, `ST_DWithin`), with Debezium CDC on `tile_changes`.
3. Map-match against a real road graph (OSM or HD map) and support polyline features.
4. MQTT distribution, signed tile snapshots and deltas, and CDN tile serving.
5. OpenTelemetry export (trace IDs are already carried into the audit trail), plus SLO dashboards.
