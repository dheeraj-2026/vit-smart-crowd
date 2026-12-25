# VIT Smart Crowd Management System — Backend Interface Contracts

**Version:** `v1`  
**Service Base URL (local dev):** `http://localhost:8000`  
**WebSocket URL (local dev):** `ws://localhost:8000/ws/live`

This document is the authoritative interface contract between the backend service and its four consumers:
1. **Hardware (Satya — ESP32):** Physical doorway sensor (`esp32-door-01`) posting to `demo_doorway`.
2. **Simulator (Zinnia):** Virtual crowd streams for `mess`, `gym`, `foodys`, and `academic_block`.
3. **Frontend (Zinnia — PWA / Admin Dashboard):** Public read-only REST + WebSocket consumers.
4. **Analytics (Sidharth — M/M/c Wait-Time & Forecast):** Python plugin interface + 5-minute rollups.

---

## 1. Common Conventions

- **Timestamps:** All timestamps are RFC 3339 **with explicit timezone offset** (e.g. `2026-12-25T19:57:22.123+05:30` or `2026-12-25T14:27:22.123Z`). Naive timestamps (missing offset) are rejected with `422 Unprocessable Entity`. The backend stores and returns UTC (`Z`).
- **Business Day / Midnight Reset:** All venues operate in `Asia/Kolkata` (`UTC+05:30`). Midnight auto-reset runs at `00:00:00+05:30`.
- **Request Correlation:** Callers may send `X-Request-ID` on ingestion requests; the backend echoes it in WebSocket `delta` messages (`request_id`) for end-to-end latency measurement.
- **CORS:** Configurable via `CORS_ORIGINS` on the backend so the PWA / Admin Dashboard can call REST endpoints directly from browser origins.

### Seeded Venues

| `venue_id` | Display Name | `is_simulated` | `capacity` | `service_channels_c` | Source |
|---|---|---|---|---|---|
| `demo_doorway` | Demo Doorway (ESP32) | `false` | 50 | 1 | Hardware (`esp32-door-01`) |
| `mess` | Main Mess | `true` | 600 | 4 | Simulator |
| `gym` | Fitness Center & Gym | `true` | 120 | 2 | Simulator |
| `foodys` | Foodys Food Court | `true` | 250 | 6 | Simulator |
| `academic_block` | Academic Block | `true` | 1000 | 4 | Simulator |

---

## 2. Authentication (`X-API-Key`)

- **Write endpoints** (`POST /api/v1/events`, `POST /api/v1/events/batch`) require header `X-API-Key: <plaintext_key>`.
- **Read endpoints** (`GET /api/v1/venues/live`, `GET /api/v1/venues/{venue_id}/rollups`, `WS /ws/live`, `GET /health/*`) are **public, read-only**, and require no API key.
- Keys are stored as SHA-256 hex digests in `api_clients`.
- **Hardware keys:** Bound to `source="hardware"`, a specific `device_id` (e.g. `esp32-door-01`), and a single `venue_id` (e.g. `demo_doorway`). Posting with a mismatched `source`, `device_id`, or `venue_id` returns `403 Forbidden`.
- **Simulator keys:** Bound to `source="simulator"` and may post to any venue with `is_simulated=true` (`mess`, `gym`, `foodys`, `academic_block`), using `device_id` matching `sim-<venue>` (or any valid `^[a-z0-9-]{3,64}$`). Posting to a non-simulated venue (`demo_doorway`) returns `403 Forbidden`.

---

## 3. Ingestion API (Hardware & Simulator)

### 3.1 Single Event — `POST /api/v1/events`

**Headers:** `X-API-Key: <key>`, `Content-Type: application/json`, optional `X-Request-ID: <id>`

**Request Body:**
```json
{
  "event_id": "3f6c1a7e-2b9d-4c51-9a0e-6d2f8b1c4e77",
  "venue_id": "demo_doorway",
  "device_id": "esp32-door-01",
  "source": "hardware",
  "direction": "IN",
  "event_ts": "2026-12-25T19:57:22.123+05:30",
  "seq": 18342,
  "buffered": false
}
```

| Field | Type | Constraints |
|---|---|---|
| `event_id` | UUID string | Required. Global idempotency key (`UNIQUE(event_id)` in DB). |
| `venue_id` | string | Required. Must be one of the seeded venues and permitted by key. |
| `device_id` | string | Required. Regex `^[a-z0-9-]{3,64}$`. Must match hardware key's `device_id`. |
| `source` | `"hardware" \| "simulator"` | Required. Must match API key's `source`. |
| `direction` | `"IN" \| "OUT"` | Required. |
| `event_ts` | RFC 3339 datetime | Required, offset-aware. Window: `now - 72h <= event_ts <= now + 30s`. |
| `seq` | integer `>= 0` | Optional per-device monotonic sequence counter (tiebreaker). |
| `buffered` | boolean | Optional, default `false`. `true` when flushed from ESP32 offline buffer. |

**Responses:**
- `202 Accepted` (new event stored):
  ```json
  { "status": "accepted", "event_id": "3f6c1a7e-2b9d-4c51-9a0e-6d2f8b1c4e77", "late": false }
  ```
- `200 OK` (idempotent duplicate — zero state change):
  ```json
  { "status": "duplicate", "event_id": "3f6c1a7e-2b9d-4c51-9a0e-6d2f8b1c4e77", "late": false }
  ```
- `401 Unauthorized` — missing/invalid/inactive `X-API-Key`.
- `403 Forbidden` — key `source`, `device_id`, or `venue_id` not permitted.
- `422 Unprocessable Entity` — malformed payload, naive timestamp, timestamp outside `[-72h, +30s]`, or unknown `venue_id`.

### 3.2 Offline-Buffer Batch Flush — `POST /api/v1/events/batch`

**Request Body (1 to 500 events):**
```json
{
  "device_id": "esp32-door-01",
  "source": "hardware",
  "events": [
    {
      "event_id": "3f6c1a7e-2b9d-4c51-9a0e-6d2f8b1c4e77",
      "venue_id": "demo_doorway",
      "device_id": "esp32-door-01",
      "source": "hardware",
      "direction": "IN",
      "event_ts": "2026-12-25T19:40:10.000+05:30",
      "seq": 18301,
      "buffered": true
    }
  ]
}
```

**Response (`202 Accepted`, partial success — valid items are committed even if others are rejected):**
```json
{
  "received": 120,
  "accepted": 97,
  "duplicates": 21,
  "late": 40,
  "rejected": [
    { "index": 7, "event_id": "8a1c...", "reason": "future_timestamp" }
  ]
}
```
Possible `reason` values: `future_timestamp`, `too_old`, `unknown_venue`, `venue_not_permitted`, `envelope_mismatch`.  
Envelope errors return `422`; batches with `> 500` events return `413 Payload Too Large`.

### 3.3 Out-of-Order & Replay Semantics

- Events are locked per venue (`SELECT ... FROM venue_live_state FOR UPDATE ORDER BY venue_id ASC`) **before** inserting into `raw_crossing_events`, so `is_late` is immutable on insert.
- **Automatic midnight rollover guard:** If a venue's `business_date < today_local` when ingestion acquires the venue lock (e.g., if the background midnight scheduler is delayed or retrying), ingestion atomically performs the rollover under the same lock—logging drift into `daily_reset_log`, recomputing `raw_occupancy` and `last_event_ts` from any events at or after local midnight (`00:00:00+05:30`), and advancing `business_date`.
- **In-order (`event_ts >= last_event_ts` and same business day):** Updates `raw_occupancy` (`±1`), runs one 1D Kalman predict/update step (`kalman_occupancy` clamped `>= 0`), advances `last_event_ts`.
- **Late, same business day (`business_day_start <= event_ts < last_event_ts`):** Updates `raw_occupancy` (`±1`, commutative). Does **not** rewind Kalman or regress `last_event_ts`. In mixed batches, the late net delta is held aside until all in-order Kalman steps complete with `R`, then applied once at batch end with higher measurement noise (`R * KALMAN_LATE_R_MULTIPLIER`).
- **Previous business day (`event_ts < business_day_start`):** Stored in `raw_crossing_events` and recomputed into `venue_5min_rollups`, leaves live state untouched, and atomically increments `daily_reset_log.late_events_after_reset` for the reset closing that event's local business date (`event_local_date + 1 day`), upserting safely if no reset row exists yet.
- **5-Minute Rollups:** Every touched `(venue_id, floor_5min(event_ts))` bucket is deterministically re-aggregated from `raw_crossing_events`.

---

## 4. Frontend Read API (PWA & Admin Dashboard)

### 4.1 Live Venue Snapshot — `GET /api/v1/venues/live`

**Response (`200 OK`):**
```json
{
  "generated_at": "2026-12-25T14:27:23.004Z",
  "ws_seq": 48211,
  "venues": [
    {
      "venue_id": "demo_doorway",
      "name": "Demo Doorway (ESP32)",
      "is_simulated": false,
      "capacity": 50,
      "raw_occupancy": 12,
      "kalman_occupancy": 11.84,
      "kalman_variance_p": 1.84,
      "occupancy_display": 12,
      "utilization": 0.24,
      "status": "low",
      "version": 12,
      "last_event_ts": "2026-12-25T14:27:22.123Z",
      "updated_at": "2026-12-25T14:27:22.410Z",
      "analytics": {
        "arrival_rate_lambda_per_min": 2.4,
        "est_wait_minutes": null,
        "forecast": null
      }
    }
  ]
}
```
- `status` thresholds on `utilization = occupancy_display / capacity`:
  - `< 0.5` → `"low"`
  - `< 0.8` → `"moderate"`
  - `< 1.0` → `"high"`
  - `>= 1.0` → `"full"`
- `raw_occupancy` is **unclamped** (negative values signal sensor drift). `kalman_occupancy` is **clamped `>= 0`**. `occupancy_display = floor(kalman_occupancy + 0.5)` (half-up rounding matching JavaScript `Math.round`).
- `version` is a per-venue monotonically increasing state version (`int`) used for WebSocket delta ordering and deduplication.

### 4.2 Historical 5-Minute Rollups — `GET /api/v1/venues/{venue_id}/rollups`

**Query Parameters:**
- `start` (optional RFC 3339 with offset, default: `end - 24h`)
- `end` (optional RFC 3339 with offset, default: `now`)
- `fill_gaps` (optional boolean, default: `true` — fills empty 5-minute buckets with zeros)

**Response (`200 OK`):**
```json
{
  "venue_id": "mess",
  "start": "2026-12-25T12:00:00Z",
  "end": "2026-12-25T14:00:00Z",
  "fill_gaps": true,
  "buckets": [
    {
      "bucket_start": "2026-12-25T12:00:00Z",
      "entries": 32,
      "exits": 18,
      "net_delta": 14,
      "cumulative_occupancy": 14,
      "arrival_rate_lambda": 6.4,
      "event_count": 50
    }
  ]
}
```
- `net_delta = entries - exits` within that 5-minute bucket.
- `cumulative_occupancy` is the running sum of `net_delta` across the returned series.
- `arrival_rate_lambda = entries / 5.0` (arrivals per minute).
- Returns `404` for unknown `venue_id`; `422` if `start >= end`, naive timestamps, or range `> 31 days`.

### 4.3 Real-Time Stream — `WS /ws/live`

On connect, the server immediately sends a `snapshot` message, then streams `delta` messages as venues update and `heartbeat` messages every 15 seconds.

**Message Types (discriminated by `type`):**

1. **`snapshot`** (on connect):
   ```json
   {
     "type": "snapshot",
     "seq": 48211,
     "server_ts": "2026-12-25T14:27:23.004Z",
     "venues": [ /* same schema as GET /api/v1/venues/live venues[] */ ]
   }
   ```
2. **`delta`** (on venue state change; batches coalesce to 1 delta per affected venue):
   ```json
   {
     "type": "delta",
     "seq": 48212,
     "server_ts": "2026-12-25T14:27:22.431Z",
     "cause": "event",
     "request_id": "b7e0...",
     "venue_id": "demo_doorway",
     "is_simulated": false,
     "raw_occupancy": 13,
     "kalman_occupancy": 12.62,
     "kalman_variance_p": 1.79,
     "occupancy_display": 13,
     "utilization": 0.26,
     "status": "low",
     "version": 13,
     "last_event_ts": "2026-12-25T14:27:22.123Z"
   }
   ```
   `cause`: `"event" | "batch" | "backfill" | "midnight_reset"`.  
   - **Single-worker deployment requirement:** The in-process WebSocket broadcaster and monotonic `seq` counter require a single Uvicorn worker (`--workers 1`).
   - **Per-venue version ordering:** Each `delta` carries the venue's monotonically increasing `version` captured inside the DB transaction. The server drops stale out-of-order deltas (`version <= last_published_version`); clients should likewise ignore any `delta` whose `version <=` the last applied `version` for that `venue_id`.
   - **Resync rule:** If a client detects a gap in `seq` **or** `seq` going backwards (e.g., after a server restart resets `seq` to `0`), it must resync via `GET /api/v1/venues/live`.
3. **`heartbeat`** (every 15 s):
   ```json
   { "type": "heartbeat", "seq": 48212, "server_ts": "2026-12-25T14:27:37.431Z" }
   ```
   Client → server messages: only `{"type": "ping"}` is accepted (others ignored).

---

## 5. Health Endpoints

- `GET /health/live` → `200 OK` `{"status": "alive"}` (liveness probe; no DB dependency).
- `GET /health/ready` → `200 OK` `{"status": "ready", "database": "ok"}` (readiness probe; executes `SELECT 1` against PostgreSQL; returns `503 Service Unavailable` if DB is unreachable).

---

## 6. Analytics Hook Contract (Sidharth)

File: `backend/app/services/analytics_interface.py`

```python
@dataclass(frozen=True)
class RollupRow:
    venue_id: str
    bucket_start: datetime
    entries: int
    exits: int
    net_delta: int
    cumulative_occupancy: int
    arrival_rate_lambda: float  # arrivals per minute

@dataclass(frozen=True)
class ForecastPoint:
    bucket_start: datetime
    predicted_occupancy: float
    predicted_wait_minutes: float | None = None

@dataclass(frozen=True)
class VenueParams:
    venue_id: str
    capacity: int
    service_channels_c: int
    service_rate_mu_per_min: float | None

class WaitTimeEstimator(Protocol):
    def estimate_wait_minutes(
        self, venue: VenueParams, lam_per_min: float, occupancy: float
    ) -> float | None: ...

class Forecaster(Protocol):
    def forecast(
        self, venue: VenueParams, history: Sequence[RollupRow], horizon_buckets: int
    ) -> list[ForecastPoint]: ...
```

- **Plugging in without editing routes:** Set `ANALYTICS_PROVIDER="your_module:register"` in `.env`. On app startup, the backend calls `register()`, which invokes `register_provider(wait=..., forecaster=...)`.
- **Non-blocking execution & timeout budget:** Both `estimate_wait_minutes` and `forecast` execute off the asyncio event loop via `asyncio.to_thread` with a configurable per-call timeout budget (`ANALYTICS_TIMEOUT_MS`, default `250` ms). Exceeding the budget logs a warning and degrades that field cleanly to `null`.
- **Caching:** Successful provider outputs are cached per `(venue_id, current_5min_bucket)` and automatically invalidated whenever providers are re-registered or cleared.
- **Strict no-DB-I/O rule:** Provider callbacks run in worker threads and **must be pure CPU / in-memory computation**. Providers must **not** touch SQLAlchemy `AsyncSession`s or perform blocking DB/network I/O; 5-minute rollup history is pre-fetched by the backend and passed in `history`.
- **Fault isolation:** Any exception or timeout raised inside a provider is logged and safely degrades that field to `null` in `GET /api/v1/venues/live` and `WS /ws/live` snapshots.
- **Forecast serialization & horizon:** When a `Forecaster` is registered, the backend passes the last 24 hours of gap-filled `RollupRow` history and `horizon_buckets=12` (60 minutes). Each `ForecastPoint` serializes in `analytics.forecast[]` as `{"bucket_start": "<RFC3339 UTC>", "predicted_occupancy": <float>, "predicted_wait_minutes": <float | null>}`.
- **Historical query helper:** `await get_rollup_history(session, venue_id, start, end, fill_gaps=True) -> list[RollupRow]`.
