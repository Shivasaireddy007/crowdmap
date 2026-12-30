# CrowdMap: Real-Time Crowdsourced Digital Mapping Platform

**System Design and Implementation Approach**

This document describes a crowdsourced map platform. Each section is written to stand on its own:

| § | Section | § | Section |
|---|---|---|---|
| 0 | Executive summary | 9 | Scalability |
| 1 | Assumptions | 10 | Security |
| 2 | Architecture | 11 | Observability and traceability |
| 3 | End-to-end event flow | 12 | Implementation approach and technology choices |
| 4 | APIs | 13 | Prototype (this repository) |
| 5 | Data model | 14 | Requirements traceability |
| 6 | Processing pipeline and decision logic | 15 | Trade-offs and future work |
| 7 | Storage strategy | | |
| 8 | Consistency model and failure handling | | |

---

## 0. Executive Summary

The goal is a city map that vehicles keep up to date for each other. A vehicle detects a change, such as a road closure. The backend checks the detection against reports from other vehicles. Within seconds, the change is published to every vehicle subscribed to that area.

**Key decisions**

1. **Detection runs on the vehicle; fusion runs on the backend.** Vehicles upload small, structured observations (type, position, attributes, confidence), not video. This cuts bandwidth by about 1000×. The backend only has to combine observations, not run computer vision.
2. **A log-centric, event-sourced pipeline.** Every observation and every map change is an immutable event in Kafka. This gives replay, an audit trail, back-pressure and loose coupling between stages.
3. **The geo-tile is the unit of sharding, ordering, versioning and subscription.** Observations are partitioned by tile. All evidence about one place is handled by one processor, and each tile has a single writer. As a result:
   - correlation needs no distributed coordination
   - each tile's version number increases monotonically
   - vehicles subscribe to the tiles they need
4. **A probabilistic confidence model.** Each candidate feature keeps a log-odds score. The score rises with positive sightings, falls with negative sightings ("I drove past and it wasn't there"), and decays over time for temporary features. Sightings are weighted by each vehicle's learned trust score. Each feature class has its own thresholds, with hysteresis. Together these handle duplicate, noisy, conflicting and late observations in one model.
5. **Two publishing speeds.** Safety-critical temporary changes (closures, obstacles) are published as **PROVISIONAL** after one confident sighting, and become **CONFIRMED** once independent vehicles agree. Permanent changes (speed limits, lanes, geometry) wait for strong agreement across many vehicles and can be routed to human review.
6. **Polyglot storage, chosen for each access pattern:**
   - Kafka for the event log
   - S3 with Iceberg as the archive
   - PostGIS for the trusted map, with spatial indexes and transactional versioning
   - Flink state for correlation
   - Redis for hot session data
   - CDN-served tile snapshots for bulk reads
7. **Consistency guarantees.** Writes are linearizable within a tile and eventually consistent across tiles. The system is effectively exactly-once, through idempotency keys and deterministic proposal IDs. Vehicles see versions in order and repair gaps automatically.

**Latency target:** a confirmed safety change is delivered to subscribed vehicles at **p95 under 5 s**. A provisional alert is delivered in **under 2 s** from upload.

---

## 1. Assumptions

| Area | Assumption | Impact on the design |
|---|---|---|
| Fleet size | 10k–50k vehicles in one city. Designed for 10× growth (multi-city). | Partition count and cell-based deployment |
| Perception | Detection runs on the vehicle. The vehicle uploads structured observations, plus image crops only when the backend asks for them. | Backend is a fusion engine. Bandwidth stays small. |
| Volume | 1–5 observations per second per vehicle → **average about 50k/s, peak about 200k/s**, each 0.5–2 KB | Kafka and stream processing are needed; an OLTP database alone can't take this |
| Positioning | GNSS + IMU error of 1–5 m, with a covariance reported per observation | Spatial association gates and weighted centroids |
| Connectivity | Connections drop. Vehicles buffer hours of data offline. | Store-and-forward, idempotency, event-time processing |
| Map structure | Road graph plus lane layer plus point/segment features, partitioned into Web-Mercator tiles at **zoom 15** (about 1.2 × 1.2 km) | Tile = shard and subscription unit |
| Ground truth | No authoritative ground truth exists. Trust is statistical, with an optional human review step and external feeds (city works permits). | Confidence model and review queue |
| Clocks | Vehicle clocks are disciplined by GNSS (within 1 s) | Event-time processing is reliable. Future timestamps more than 30 s ahead are rejected. |

---

## 2. Architecture

```mermaid
flowchart LR
  subgraph V["Vehicle"]
    P["Perception<br/>(on-board ML)"] --> OB["Observation builder"]
    OB --> OX[("Local outbox<br/>SQLite, priority")]
    MC[("Local map cache<br/>+ tile versions")]
  end

  subgraph E["Edge"]
    GW["API Gateway<br/>mTLS, rate limit"] --> ING["Ingest service<br/>auth · schema · dedup"]
  end

  subgraph C["Core pipeline (per-tile partitions)"]
    K1[["Kafka: obs.raw<br/>key = tile_id"]]
    VAL["Validator +<br/>Map-matcher"]
    K2[["Kafka: obs.validated"]]
    DLQ[["obs.rejected (DLQ)"]]
    FUS["Correlator / Fusion<br/>(Flink, keyed by tile)"]
    K3[["Kafka: map.proposals"]]
    W["Map State Writer<br/>single writer per tile"]
    K4[["Kafka: map.changes<br/>(via outbox / CDC)"]]
    RQ["Human review queue"]
  end

  subgraph S["Storage"]
    PG[("PostgreSQL + PostGIS<br/>current + history")]
    S3[("S3 / Iceberg<br/>raw archive, tiles")]
    RD[("Redis<br/>sessions, versions")]
  end

  subgraph D["Serving"]
    API["Map Query API"]
    TB["Tile builder"] --> CDN["CDN"]
    DS["Distribution<br/>MQTT / WebSocket"]
  end

  OX -- "gRPC / MQTT" --> GW
  ING --> K1 --> VAL --> K2 --> FUS --> K3 --> W
  VAL --> DLQ
  W --> PG
  PG -. CDC .-> K4
  W --> RQ
  K4 --> DS --> MC
  K4 --> TB
  K1 --> S3
  API --> PG
  MC -- "GET tiles / changes" --> CDN
  MC -- "GET changes?since" --> API
```

### Components

| Component | Responsibility | Stateless? |
|---|---|---|
| **Vehicle SDK** | Builds observations with idempotency keys. Keeps a durable priority outbox. Uploads with retry. Maintains a local map with per-tile versions. Emits **negative observations** for known features that should be visible but aren't. | — |
| **API Gateway** | mTLS termination, device certificate check, per-vehicle rate limits | Yes |
| **Ingest service** | Validates the token against the vehicle, checks the schema, deduplicates on `(vehicle_id, seq_no)`, computes `tile_id`, produces to Kafka, then acks | Yes |
| **Validator / Map-matcher** | Plausibility checks: implied speed, clock skew, service area, sensor health. HMM map-matching to edge and lane. Sends rejects to the DLQ with a reason code. | Mostly |
| **Correlator / Fusion** | Associates observations with tracks, accumulates evidence, decays it, votes on attributes, and decides CREATE / UPDATE / RETIRE / INVALID | Stateful (keyed) |
| **Map State Writer** | Applies a proposal in one transaction: feature row, version row, tile version, outbox row. Idempotent on proposal ID. | Partition-owned |
| **Distribution** | Pushes deltas on `tiles/{tile_id}` topics. Serves catch-up on subscribe. | Session state in Redis |
| **Tile builder** | Rebuilds tile snapshots (MVT/protobuf), writes them to S3, invalidates the CDN | Yes |
| **Map Query API** | Region queries, tile deltas, history and time-travel, road graph and routing, admin override | Yes |

---

## 3. End-to-End Event Flow (Road Closure)

```mermaid
sequenceDiagram
  autonumber
  participant A as Vehicle A (detects)
  participant I as Ingest
  participant K as Kafka (tile partition)
  participant F as Fusion (tile owner)
  participant W as Map Writer + PostGIS
  participant D as Distribution
  participant B as Vehicle B (subscribed)

  A->>A: Perception: ROAD_CLOSURE p=0.9 → outbox (P0)
  A->>I: UploadBatch [(A, seq=42), ...]
  I->>I: auth, schema, dedup(A,42), tile_id
  I->>K: produce(key=tile_id) acks=all
  I-->>A: Ack(accepted=[42]) → outbox entry deleted
  K->>F: obs (event time t)
  F->>F: associate → new track, L += w·logit(0.9)
  F->>W: Proposal CREATE status=PROVISIONAL (id deterministic)
  W->>W: TX: feature v1, feature_version, tile v+1, outbox
  W->>D: map.changes delta (tile, v+1)
  D->>B: push delta (base=v)
  B->>B: base matches local → apply, reroute
  Note over A,B: Vehicle C confirms a few seconds later
  F->>W: Proposal UPDATE status=CONFIRMED
  W->>D: delta (tile, v+2) → B
  Note over A,B: Closure is cleared. Vehicles pass and send negative observations.
  F->>W: Proposal RETIRE (L below retire threshold)
  W->>D: delta (tile, v+3) → B removes the closure
```

**Latency budget for P0 (safety) observations:**
- vehicle upload: < 1 s
- ingest to Kafka: about 50 ms
- validation and map-matching: about 100 ms
- fusion: about 50 ms
- commit: about 30 ms
- push: about 300 ms

That adds up to **under 2 s for a provisional alert**. Confirmation also waits for a second vehicle to pass, so it depends on traffic density. The platform's own share of that latency stays under 2 s.

**Offline and late path:** a vehicle that was offline drains its outbox in priority order, P0 first. Its late observations are processed by **event time**: their weight is decayed by their age, and they **cannot override a retirement decision made after they were captured** (see §6.5).

---

## 4. APIs

### 4.1 Vehicle → Cloud (ingestion)

gRPC over HTTP/2 with mutual TLS. MQTT is an alternative transport for constrained links. The prototype exposes the same contract as REST/JSON.

```protobuf
service Ingest {
  rpc UploadBatch(ObservationBatch) returns (UploadAck);            // idempotent
  rpc StreamObservations(stream Observation) returns (stream Ack);  // P0 low latency
}

message Observation {
  string vehicle_id = 1;
  uint64 seq_no     = 2;     // (vehicle_id, seq_no) = idempotency key
  int64  event_time_ms = 3;  // capture time (event time)
  Pose   pose = 4;           // lat, lon, heading, horizontal accuracy / covariance
  FeatureType type = 5;      // ROAD_CLOSURE, CONSTRUCTION_ZONE, OBSTACLE, POTHOLE,
                             // SPEED_LIMIT, TRAFFIC_SIGN, LANE_MARKING, ROAD_GEOMETRY
  Geometry geometry = 6;     // point / polyline (WGS84)
  map<string,string> attributes = 7;  // {"value":"50"}, {"lane_type":"dashed"}
  float  confidence = 8;     // perception confidence [0..1]
  bool   negative = 9;       // "I passed here and did NOT see a <type>"
  string target_feature_id = 10;  // optional: negative evidence about a known feature
  int32  lane_index = 11;
  Priority priority = 12;    // P0 safety, P1 normal, P2 bulk
  string trace_id = 13;      // propagated end to end
  string sw_version = 14;    // perception software version
}

message UploadAck {
  repeated uint64 accepted   = 1;
  repeated uint64 duplicates = 2;   // already stored: safe to delete from outbox
  repeated Reject rejected   = 3;   // reason codes; do not retry
}
```

### 4.2 Map retrieval and sync (REST; snapshots are CDN-cacheable)

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/v1/tiles/{z}/{x}/{y}` | Tile snapshot. `ETag` = tile version. |
| GET | `/v1/tiles/{z}/{x}/{y}/changes?since=V` | Ordered deltas after version V. Returns `410 Gone` if V is past retention, in which case the client refetches the snapshot. |
| GET | `/v1/features?bbox=minLon,minLat,maxLon,maxLat&types=&min_confidence=` | Region query (PostGIS GiST index) |
| GET | `/v1/features/{id}` | Current state |
| GET | `/v1/features/{id}/history` | All versions, with contributing observation IDs and the rule that decided each change |
| GET | `/v1/map/as-of?bbox=…&ts=…` | Time-travel: the map as it was at time `ts` |
| GET | `/v1/graph?bbox=…` | Road connectivity: intersections, roads (lanes, speed limit, lane markings, hazards, closure status) and adjacency over passable roads |
| GET | `/v1/route?bbox=…&from=lat,lon&to=lat,lon` | Shortest passable route; avoids CLOSED roads and penalises POSSIBLY_CLOSED ones |

### 4.3 Subscriptions (push)

* **MQTT** topic `tiles/{z}/{x}/{y}`, QoS 1, persistent session. Alternatively, **WebSocket / gRPC stream** `Subscribe`.
* On subscribe, the client sends `{tile_id: local_version}`. The server first replays the missing deltas, then streams live deltas.
* Each delta has the form `{tile_id, version, base_version, change_type, feature}`. A client applies it only if `base_version == local_version`. Otherwise it runs a gap repair through `/changes?since=`.

### 4.4 Operations

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/admin/features/{id}/override` | Manual correction (status or attributes), with a mandatory reason. Audited. |
| POST | `/v1/external-events` | Authoritative feeds such as city works permits (design only) |
| GET | `/v1/admin/metrics` | Pipeline counters and latency |
| GET | `/v1/admin/review-queue` | Pending high-impact permanent changes (design only) |

---

## 5. Data Model

```mermaid
erDiagram
  OBSERVATION }o--|| VEHICLE : "reported by"
  OBSERVATION }o--o| FEATURE : "evidence for"
  FEATURE ||--|{ FEATURE_VERSION : "has history"
  FEATURE_VERSION }o--|| TILE_CHANGE : "published as"
  TILE ||--|{ TILE_CHANGE : "ordered deltas"
  FEATURE }o--|| TILE : "anchored in"
  FEATURE }o--o| EDGE : "located on"
  EDGE ||--o{ LANE : has
  NODE ||--o{ EDGE : connects

  OBSERVATION {
    string obs_id PK "hash(vehicle_id, seq_no)"
    string vehicle_id
    bigint seq_no
    timestamp event_time
    timestamp ingest_time
    string tile_id
    string type
    geometry geom
    json attributes
    float confidence
    bool negative
    string trace_id
  }
  FEATURE {
    uuid feature_id PK
    string type
    string lifecycle "PERMANENT | TEMPORARY"
    string status "PROVISIONAL | CONFIRMED | RETIRED"
    string tile_id
    geometry geom "GiST index"
    json attributes
    float confidence
    int version
    timestamp valid_from
    timestamp valid_to
    timestamp last_observed_at
  }
  FEATURE_VERSION {
    uuid feature_id PK
    int version PK
    string change_type "CREATE | UPDATE | RETIRE | OVERRIDE"
    json snapshot
    string proposal_id UK
    json evidence_obs_ids
    string decided_by "rule version or user"
    string reason
    timestamp committed_at
  }
  TILE {
    string tile_id PK "z/x/y"
    bigint version "monotonic"
  }
  TILE_CHANGE {
    string tile_id PK
    bigint version PK
    uuid feature_id
    string change_type
    json payload
  }
  VEHICLE {
    string vehicle_id PK
    float trust_alpha
    float trust_beta
    string sw_version
    bool revoked
  }
```

**Notes**

* **Observations are not stored in the OLTP database.** They live in Kafka (7 days) and in Iceberg/Parquet on S3 (long term). The map database only stores *decisions*, together with the IDs of the observations that justified them.
* **`FEATURE_VERSION` is append-only** and bitemporal: `valid_from`/`valid_to` record when something was true on the road, and `committed_at` records when we learned it. This is what makes audit and time-travel queries possible.
* **`TILE_CHANGE` doubles as the transactional outbox.** It is written in the same transaction as the feature change. CDC (Debezium) or a relay then publishes it, so there is no dual-write problem.
* **Candidates** (tracks not yet published) exist only in fusion state (Flink keyed state with RocksDB, checkpointed to S3). They are cheap and short-lived, and they do not pollute the map.
* The **road graph** (`NODE`, `EDGE`, `LANE`) uses the same versioning pattern. Geometry changes are permanent features with the strictest policy.

---

## 6. Processing Pipeline and Decision Logic

### 6.1 Stages

```mermaid
flowchart LR
  A["Ingest<br/>auth · schema · dedup"] --> B["Validate<br/>skew · lateness · speed · area · confidence"]
  B -->|reject| R[("DLQ + reason")]
  B --> C["Map-match<br/>edge, lane"]
  C --> D["Associate<br/>type + gate + heading + lane"]
  D --> E["Evidence update<br/>log-odds, decay, trust"]
  E --> F["Attribute vote"]
  F --> G{"Decide"}
  G -->|"threshold crossed"| H["Proposal<br/>CREATE / UPDATE / RETIRE"]
  G -->|"below threshold"| I["Keep as candidate"]
  I -->|"TTL expired"| J["INVALID<br/>trust penalty"]
  H --> K["Map Writer (tx)"] --> L["map.changes → vehicles"]
```

### 6.2 Validation (stateless or per-vehicle state)

| Check | Rejection reason |
|---|---|
| Token's vehicle ≠ payload `vehicle_id` | `unauthorized_vehicle` |
| Schema, coordinate ranges, enum types | `invalid_schema` (rejected at the API layer) |
| `event_time > now + 30 s` | `future_timestamp` |
| `now − event_time > max_lateness(type)` | `too_late` (archived, not fused) |
| Outside the city service area | `out_of_service_area` |
| `confidence < min_confidence(type)` | `low_confidence` |
| Implied speed from the vehicle's previous fix > 70 m/s | `implausible_motion` (GPS jump or spoofing) |
| `(vehicle_id, seq_no)` already seen | Not a reject: acked as a `duplicate` so the vehicle clears its outbox |

### 6.3 Association

An observation joins the **best existing track** that meets all of these conditions:
- same feature type
- distance within the type's gate (for example 15 m for signs, 40 m for closures)
- compatible heading, within 45°, where present. This keeps signs on opposite carriageways apart.
- same lane index, where present

If no track qualifies, a new **candidate** track is created. In production, association runs on the map-matched `edge_id` first, which makes it O(1) per edge, and then on distance.

**Polyline features** (road geometry, lane markings):
- Both lines are resampled to 16 evenly spaced points.
- Distance is the mean point-to-point distance, trying both directions, because vehicles trace a road either way.
- Fusion is a per-vertex weighted average, oriented to match the existing line.
- A point observation, such as a negative sighting, is matched to a polyline by point-to-line distance.

### 6.3a Road connectivity and lane-level information

Confirmed `ROAD_GEOMETRY` polylines become **edges** of a road graph. Their endpoints are snapped together within 12 m into shared **nodes** (intersections), and this snapping is what gives the map connectivity.

Live features are attached to the road they lie on, within 25 m:
- closures: the road becomes **CLOSED** when confirmed, or **POSSIBLY_CLOSED** when provisional
- hazards: obstacles, construction, potholes
- the nearest speed limit
- lane-level data: the lane count from the road's attributes, and lane markings keyed by `lane_index`

Routing works as follows:
- CLOSED roads are removed from the adjacency list.
- POSSIBLY_CLOSED roads cost 5× their length.
- One-way roads are traversed in one direction only.

A vehicle runs the same graph build on its **local** map. So "consuming an update" means the vehicle reroutes as soon as the closure delta arrives.

In production, the tile builder materialises the graph per tile and feeds the routing engine. New road segments go through the strictest policy: five or more vehicles, and optionally human review.

### 6.4 Evidence model

Each track keeps a log-odds score `L`. Confidence is `sigmoid(L)`.

```
w        = trust(vehicle)                         # learned Beta(α,β) mean, clamped to [0.1, 1]
positive : L ← L + w · logit(clip(p, 0.5, 0.99))
negative : L ← L − w · k_neg(type)
decay    : L(t) = L(t0) · 0.5^((t − t0) / half_life(type))   # temporary classes only
```

* **One vote per vehicle per pass.** A vehicle that re-reports the same track within `pass_window` (60 s) adds no further evidence. This stops one parked or noisy car from voting 50 times.
* **Distinct-vehicle quorum.** Confirmation needs `L ≥ confirm_L` **and** at least `confirm_min_vehicles` distinct vehicles.
* **Hysteresis.** The retire threshold sits well below the publish threshold, so the map does not flap.
* **Trust learning.** When a track is confirmed, its contributors get α+1. When a candidate expires uncorroborated, its contributors get β+1. In production this is also aggregated per `sw_version`, to catch a bad perception release.

### 6.5 Time: duplicates, delay and ordering

* **Event time, not arrival time.** Decay is computed in event time. A late observation's contribution is decayed by its age relative to the track: `Δ · 0.5^((t_track − t_obs)/half_life)`. A three-hour-old sighting therefore carries almost no weight against fresh evidence.
* **The watermark is the decision clock.** Each partition's watermark is the maximum event time it has seen. Decisions made while processing are evaluated at the watermark, which keeps them deterministic on replay. A periodic `tick(now)` handles decay and expiry when no traffic arrives.
* **Tombstones.** A retired track is kept as a tombstone for some hours. A late observation **captured before the retirement** that matches a tombstone is ignored as `stale_after_retire`. Without this, a vehicle coming back online could re-close a road that was reopened after its sighting. Observations captured *after* the retirement start a new candidate, which is the "it closed again" case.
* **Duplicates.** Duplicates are removed at ingest and again inside the processor using `obs_id`. Proposal IDs are deterministic, `hash(track_id, sequence)`, and the writer enforces a unique `proposal_id`. Replaying any part of the log is therefore safe.

### 6.6 Decision policy (configuration, not code)

| Class | Lifecycle | Gate | Provisional | Confirm | Retire | Half-life |
|---|---|---|---|---|---|---|
| ROAD_CLOSURE | Temporary | 40 m | 1 vehicle, L ≥ 1.2 | ≥ 2 vehicles, L ≥ 2.5 | L ≤ 0.4 | 2 h |
| OBSTACLE | Temporary | 25 m | 1 vehicle, L ≥ 1.2 | ≥ 2 vehicles, L ≥ 2.5 | L ≤ 0.4 | 15 min |
| CONSTRUCTION_ZONE | Temporary | 60 m | 1 vehicle, L ≥ 1.5 | ≥ 3 vehicles, L ≥ 3.0 | L ≤ 0.5 | 6 h |
| POTHOLE | Semi-permanent | 8 m | — | ≥ 3 vehicles, L ≥ 3.0 | L ≤ 0.5 | 30 days |
| SPEED_LIMIT / TRAFFIC_SIGN | Permanent | 20 m | — | ≥ 3 vehicles, L ≥ 3.0 | L ≤ 0.5 (negatives) | ∞ |
| LANE_MARKING | Permanent | 10 m | — | ≥ 3 vehicles, L ≥ 3.0 | L ≤ 0.5 | ∞ |
| ROAD_GEOMETRY | Permanent | 15 m | — | ≥ 5 vehicles, L ≥ 5.0, plus review | Review | ∞ |

### 6.7 New, update or invalid

| Outcome | Condition |
|---|---|
| **New** (`CREATE`) | No matching published feature, and the candidate crosses the provisional or confirm threshold |
| **Update** (`UPDATE`) | Any of: status PROVISIONAL → CONFIRMED; the attribute vote winner changes; the centroid moves more than the update distance |
| **Retire** (`RETIRE`) | Evidence decays or negative evidence pushes `L` below the retire threshold. Or an operator overrides. |
| **Invalid** | Fails validation (DLQ). Or the candidate expires before crossing any threshold, which also costs the contributing vehicles trust. Or it is stale relative to a tombstone. |

### 6.8 Conflicting attributes (for example, 50 vs 30 km/h)

The system keeps **each vehicle's latest opinion** of each attribute. Only opinions inside a recency window (`attr_window`) count, and they are weighted by trust. The published value changes only when **all** of these hold:
- a challenger leads the current value by a margin (1.5×)
- the challenger is supported by at least `confirm_min_vehicles` distinct vehicles

A single misread (80 instead of 50) is outvoted. A real sign replacement wins once enough vehicles have seen it, because the old opinions age out of the window.

### 6.9 Feature lifecycle

```mermaid
stateDiagram-v2
  [*] --> Candidate: first observation
  Candidate --> Provisional: L ≥ provisional_L (temporary classes)
  Candidate --> Confirmed: L ≥ confirm_L and quorum
  Candidate --> Invalid: TTL expired (trust penalty)
  Provisional --> Confirmed: corroborated
  Provisional --> Retired: decay / negatives (false alarm)
  Confirmed --> Confirmed: attribute or position UPDATE
  Confirmed --> Retired: decay / negatives / override
  Retired --> [*]: tombstone kept for late-data protection
  Invalid --> [*]
```

---

## 7. Storage Strategy

| Store | Holds | Why |
|---|---|---|
| **Kafka** (3 AZs, RF=3, `min.insync.replicas=2`, 7-day retention) | `obs.raw`, `obs.validated`, `map.proposals`, `map.changes`, DLQs | Durable buffer, per-key ordering, replay, consumer isolation |
| **S3 + Apache Iceberg (Parquet)** | Raw observations, rejects, media crops, Flink checkpoints, tile snapshots | Cheap and unlimited. Supports reprocessing, ML training, audits and time travel at the data-lake level. |
| **PostgreSQL + PostGIS** (Patroni HA: primary + synchronous standby + read replicas; **Citus** sharding by `tile_id` beyond one city) | Current features, road graph, version history, tile change log, applied proposals | Spatial indexes (GiST), ACID transactions for versioned commits, mature tooling. Post-fusion write rates are low (thousands per minute). One city's map is only a few GB. |
| **Flink keyed state** (RocksDB) | Candidates, tracks, dedup windows, vehicle trust | Millisecond stateful correlation with no database round trips. Exactly-once checkpoints. |
| **Redis** | Ingest dedup window, session and subscription registry, per-tile current version, rate limits | Hot, small, latency-critical data |
| **CDN** | Signed tile snapshots | Bulk map reads scale without touching the database |

**Why not Cassandra or DynamoDB for the map?** High-volume writes never reach the map store, because fusion reduces about 50k observations per second to a handful of changes. What the map store needs is **spatial queries and transactions**, and PostGIS is the best fit for that.

**Retention:**
- raw observations: 30 days in hot storage, then anonymized aggregates
- feature history: kept indefinitely (audit)
- tile change log: 7 days. Older clients refetch the snapshot.

---

## 8. Consistency Model and Failure Handling

### 8.1 Consistency

| Scope | Guarantee | Mechanism |
|---|---|---|
| Within a tile | **Linearizable writes, total order of versions** | One Kafka partition → one writer. Tile version incremented in the same transaction. |
| Across tiles | **Eventual consistency** (seconds) | Independent partitions. A feature is owned by the tile of its anchor point. |
| Vehicle view | **Monotonic reads per tile**, no gaps | `base_version` check plus gap repair through `/changes?since` |
| Processing | **Effectively exactly-once** | At-least-once transport, plus `obs_id` dedup, deterministic `proposal_id`, and a unique constraint in the writer |
| Read-your-writes | Not required for vehicles | A vehicle applies its own detection to its local map immediately |

### 8.2 Failure handling

| Failure | Detection | Handling |
|---|---|---|
| Vehicle offline or flaky link | Upload fails | Durable outbox with priority. Exponential backoff with jitter. Bounded size: P2 data dropped first. Cached map; temporary features fade locally after their TTL. |
| Lost ack → retry | — | Idempotent `(vehicle_id, seq_no)`. Returned as `duplicates` so the vehicle clears the outbox. |
| Ingest node crash | Load-balancer health checks | Stateless. The vehicle retries. |
| Kafka broker or AZ loss | Under-replicated partitions | RF=3, ISR=2, rack-aware placement. Idempotent producers. |
| Fusion task crash | Checkpoint / heartbeat | Restore the last checkpoint (about 10 s) and replay from offsets. Dedup plus deterministic proposals make replay safe. |
| Map writer crash | Consumer-group rebalance | A new owner resumes from the committed offset. Already-applied proposals are skipped. |
| PostGIS primary failure | Patroni | Synchronous standby promoted (RPO ≈ 0, RTO < 30 s). Proposals wait in Kafka, so nothing is lost. |
| Distribution node failure | Client disconnect | The client reconnects with its `{tile: version}` and the server replays the gap |
| Poison message | Exception in a stage | DLQ with reason and an alert. The partition is never blocked. |
| Bad fusion rule or bad perception release | Precision drops / sudden spike in detections | Versioned rules behind feature flags. Roll back, then **replay the affected tiles** from the log. Down-weight trust by `sw_version`. Operator override. |
| Region outage | — | Vehicles keep the last good map. The CDN serves stale tiles. A warm standby region with MirrorMaker-replicated Kafka takes over. |
| Traffic surge (events, storms) | Consumer lag | Kafka absorbs it. Autoscale on lag. **Separate P0 topics** so safety traffic never waits behind bulk traffic. |

---

## 9. Scalability

* **Horizontal at every stage.** Ingest, validation, the query API and the tile builder are stateless. Fusion and the writer scale by partition, with 256 partitions per city as headroom.
* **Hot spots** (downtown, highway interchanges): an adaptive quadtree splits dense tiles to zoom 16–17 for *partitioning*, while clients still receive zoom-15 tiles. Flink key groups are rebalanced.
* **Reads:** most traffic is tile snapshots from the CDN, with deltas served from Redis or the change log. PostGIS read replicas handle ad-hoc queries.
* **Push fan-out** is naturally bounded, because only vehicles near a tile subscribe to it. The MQTT cluster is sharded by topic prefix.
* **Multi-city:** a **cell-based deployment**, with one complete stack (Kafka, Flink, PostGIS, MQTT) per metro area. This limits the blast radius and keeps data in the region. A thin global layer handles identity, fleet registry and the archive.
* **Rough capacity:**
  - 200k obs/s × 1 KB ≈ 200 MB/s into Kafka: about 12 brokers with RF=3
  - about 40 Flink task slots
  - map writes under 100/s per city

---

## 10. Security

* **Device identity:** each vehicle has an X.509 certificate, with its private key in a TPM or HSM, provisioned at manufacture. The gateway requires mTLS. Short-lived tokens (15 min) are bound to `vehicle_id`. Revocation goes through a CRL/OCSP and a Redis deny list.
* **Data integrity:**
  - Observation batches are signed by the vehicle.
  - Tile snapshots and deltas are signed by the backend (Ed25519). Vehicles verify them before use, so a man-in-the-middle cannot inject a fake road closure.
* **Abuse resistance:**
  - plausibility checks (implied speed, clock skew, service area)
  - Sybil and spoofing heuristics
  - per-vehicle rate limits
  - trust weighting, so no single source can confirm a change
  - authoritative feeds, so no single vehicle can make a change permanent
* **Privacy:**
  - faces and plates are blurred on the vehicle before any media upload
  - trajectories are pseudonymized in the archive
  - raw positions are kept for 30 days only
  - KMS encryption at rest, TLS 1.3 in transit
* **Internal:** service-mesh mTLS, least-privilege IAM, every admin override audited with user and reason.

---

## 11. Observability and Traceability

* **End-to-end tracing (OpenTelemetry).** The vehicle creates a `trace_id` for each observation. It is carried in gRPC metadata and Kafka headers through every stage and **stored in the feature version's evidence**. This makes it possible to answer "why did the map show this road closed at 10:42?", from the map change back to the exact observations, vehicles and rule version.
* **SLIs and SLOs:**
  - **capture → vehicle-received latency (P0), p95 under 5 s**
  - per-stage latency
  - Kafka consumer lag
  - DLQ rate by reason
  - provisional → confirmed ratio
  - false-positive rate (reversals and reviews)
  - map freshness: `now − last_observed_at` per class
  - coverage: tiles with no recent passes
* **Data-quality dashboards:**
  - trust drift by vehicle and by `sw_version`
  - attribute conflict rate
  - spikes in detections per tile (to detect incidents or attacks)
* **Alerting:** SLO burn rates, lag, DLQ spikes, and anomalous changes in closure counts.

---

## 12. Implementation Approach and Technology Choices

| Concern | Choice | Alternatives and why not |
|---|---|---|
| Ingest service | Go (or Rust) gRPC behind Envoy | REST/JSON is too verbose for constrained links |
| Vehicle transport | gRPC streaming for P0, batch upload for bulk, MQTT for push | MQTT alone has weaker request/ack semantics for bulk uploads |
| Event log | Apache Kafka (MSK / Confluent) | Pulsar is viable; Kafka's ecosystem (Flink, Debezium, Connect) is more mature |
| Stream processing | **Apache Flink**: event time, watermarks, keyed state, exactly-once | Kafka Streams is simpler, but its late-data and large-state tooling is weaker |
| Map database | **PostgreSQL + PostGIS** (Citus later) | Cassandra with geohash has no spatial queries or transactions |
| Spatial indexing | Quadkey tiles for partitioning, GiST for queries, H3 for analytics | — |
| Push | EMQX / HiveMQ MQTT cluster | A custom WebSocket fan-out would be more to operate |
| Platform | Kubernetes, Terraform, Flink operator, Argo CD | — |

### Build phases

1. **Foundation (weeks 1–3):** protobuf schemas; vehicle SDK with outbox; ingest → Kafka → S3 archive; **fleet simulator** that replays drives with injected noise, duplicates, delay and conflicts.
2. **Map core (weeks 3–6):** PostGIS schema with versioning; writer with outbox and CDC; tile builder; tile and changes APIs.
3. **Fusion (weeks 5–10):** map-matching; association; evidence model. P0 classes come first, then signs, potholes and lanes. Thresholds live in configuration.
4. **Propagation (weeks 8–11):** MQTT distribution; client delta and version handling; gap repair.
5. **Hardening (weeks 10–14):** trust learning; review queue; chaos tests (kill brokers, writers and the DB primary); load tests at 3× peak; security review; SLO dashboards.

### Testing strategy

* **Deterministic replay:** recorded or simulated observation logs run through the pipeline, with assertions on the resulting map and latency. This is also the regression suite for fusion rule changes.
* **Scenario tests:**
  - closure opens and clears
  - sign replaced
  - GPS drift and teleport
  - single noisy vehicle
  - offline vehicle dumping a backlog after the road reopened
* **Property tests:** tile versions are monotonic; duplicates never change state; replay produces an identical map.
* **Shadow mode:** a new fusion version runs on live traffic and its diff is reviewed before promotion.

---

## 13. Prototype (This Repository)

The prototype implements the **core logic of the whole flow** in one Python process. The production infrastructure is replaced by small in-process equivalents with the same semantics:

| Production | Prototype | Module |
|---|---|---|
| Vehicle SDK (outbox, local map, gap repair) | `VehicleAgent` | `crowdmap/vehicle.py` |
| Gateway auth (mTLS + JWT) | HMAC bearer tokens bound to `vehicle_id` | `crowdmap/auth.py` |
| Ingest + validation | `Validator` + dedup | `crowdmap/validation.py` |
| Kafka (partitioned by tile, offsets, replay) | `PartitionedLog` | `crowdmap/bus.py` |
| Flink fusion job | `FusionEngine` (association, log-odds, decay, trust, votes, tombstones, watermark) | `crowdmap/fusion.py` |
| Per-class policy | `POLICIES` | `crowdmap/policy.py` |
| Road graph / routing (tile builder + routing engine) | `build_graph`, `shortest_path` | `crowdmap/roadgraph.py` |
| PostGIS + outbox | SQLite with the same schema (versions, tile change log, applied proposals) | `crowdmap/store.py` |
| MQTT distribution | `SubscriptionHub` + WebSocket endpoint | `crowdmap/distribution.py` |
| Map Query API | FastAPI | `crowdmap/api.py` |
| Fleet simulator | Scripted city scenario | `crowdmap/simulator.py` |

The prototype **does** implement polyline road geometry and lane markings, road connectivity (a graph with shared intersections), closure-aware routing, and lane-level attributes.

Out of scope for the prototype, covered by this design:
- multi-node deployment
- HMM map-matching of raw GPS traces against an existing base map (the prototype fuses the polylines that vehicles report)
- tile snapshot building and CDN
- certificate-based identity and TLS termination
- the human review UI

---

## 14. Requirements Traceability

| # | Requirement | Design section | Prototype |
|---|---|---|---|
| — | Observation types: road geometry and connectivity | §6.3, §6.3a | `ROAD_GEOMETRY` polylines, `roadgraph.py`, `GET /v1/graph` |
| — | Observation types: lane markings and lane-level information | §6.3, §6.3a | `LANE_MARKING` + `lane_index`, lane count per road |
| — | Observation types: speed limits, signs, potholes, closures, construction, obstacles | §6.6 | `policy.py` (one policy per class) |
| F1 | Ingest from a large fleet | §2, §4.1, §9 | `POST /v1/observations:batch`, `bus.py` |
| F2 | Validate and process | §6.2 | `validation.py` |
| F3 | Duplicates, delays, noise, conflicts | §6.4–6.8 | `validation.py`, `fusion.py` (dedup, decay, tombstones, quorum, votes) |
| F4 | Correlate across vehicles | §6.3–6.4 | `fusion.py` association + distinct-vehicle quorum |
| F5 | New, update or invalid | §6.7 | `fusion.py` decide / expire |
| F6 | Latest trusted map | §5, §7 | `store.py` features table |
| F7 | Propagate to subscribers | §3, §4.3 | `distribution.py`, WebSocket `/v1/subscribe`; the vehicle reroutes (`VehicleAgent.route`) |
| F8 | Temporary and permanent changes | §6.6, §6.9 | `policy.py` lifecycle + half-life |
| F9 | Region retrieval | §4.2 | `GET /v1/features?bbox`, `GET /v1/tiles/...`, `GET /v1/graph?bbox` |
| F10 | History and audit | §5 | `GET /v1/features/{id}/history`, `GET /v1/map/as-of` |
| NF | Availability, fault tolerance | §8.2 | Replay-safe idempotency (tested) |
| NF | Horizontal scalability | §9 | Tile-partitioned log |
| NF | Low latency | §3 | Provisional fast path |
| NF | Geospatial efficiency | §7 | Tile + bbox index (GiST in production) |
| NF | Accuracy and confidence | §6.4 | Log-odds, trust, quorum |
| NF | Eventual consistency | §8.1 | Tile versions + gap repair |
| NF | Security | §10 | Vehicle-bound tokens, admin role |
| NF | Intermittent connectivity | §8.2 | Vehicle outbox, `duplicates` ack, late data handling |
| NF | Observability | §11 | `trace_id` → evidence, `/v1/admin/metrics` |

---

## 15. Trade-offs and Future Work

* **Latency vs. accuracy:** resolved with two publishing speeds. Consumers act on `status` and `confidence`; for example, a planner may avoid a PROVISIONAL closure but not report it to the driver as certain.
* **Single writer per tile:** after fusion, write rates are tiny. Serializing per tile costs almost nothing and avoids distributed locks.
* **The cost of event sourcing:** storing every observation is expensive, but it is what makes the system auditable and lets us re-derive the map when algorithms improve. Both are explicit requirements.
* **Eventual consistency across tiles:** accepted. Vehicles need local correctness, and cross-tile skew lasts only seconds.
* **Future work:**
  - learned (ML) association for complex junctions and lane geometry
  - active sensing: ask vehicles routed near an uncertain feature to look and confirm
  - fusion with authoritative city feeds
  - per-region trust calibration
  - differential privacy for trajectory analytics
