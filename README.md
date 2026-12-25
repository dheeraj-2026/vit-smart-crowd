# Smart Crowd Management System for VIT

**Privacy-First IoT + Queueing Theory + Predictive Forecasting for Intelligent Campus Mobility**

> **VIT Vellore — Multidisciplinary Project**  
> **Faculty Guide:** Dr. Anuradha D (School of Advanced Sciences, Dept. of Mathematics)  
> **Team:** Satya (Hardware Lead, ECE) · Dheeraj Mittal (Backend & Integration Lead, CSE) · Sidharth (Queueing & Forecasting, CSE) · Zinnia (Frontend PWA & Simulation, CSE)

---

## Project Overview

Campus hotspots at VIT (mess halls, gyms, Foodys, academic blocks) suffer from 15–25 minute peak-slot queues with zero live visibility. Traditional doorway counters accumulate drift, ignore class-change surges, and cannot translate headcount into actual wait times.

This system solves that end-to-end with **zero cameras and zero biometrics**:
1. **Sensing Layer (Satya):** Dual IR break-beam doorway rig + ESP32 microcontroller with offline ring-buffer queuing during Wi-Fi drops.
2. **Ingestion & Streaming Core (Dheeraj):** FastAPI + PostgreSQL 16 dual-state backend with strict idempotency, out-of-order replay safety, 1D Kalman drift filtering, 5-minute rollups, and sub-second WebSockets.
3. **Mathematical & Forecasting Core (Sidharth):** M/M/c multi-server queueing, Little's Law (`W = L / λ`), 15–60 minute forecasting ladder (Seasonal-Naive → Holt-Winters → XGBoost/LSTM), and anti-herding load optimization.
4. **Action & Simulation Layer (Zinnia):** Mobile-first Student PWA, Admin Analytics Dashboard, and a 4-venue virtual campus simulator (`mess`, `gym`, `foodys`, `academic_block`) running alongside the physical doorway rig (`demo_doorway`).

---

## Current Build Status

| Module | Owner | Status | Branch / Entry Point |
| :--- | :--- | :--- | :--- |
| **Backend Core, DB, Kalman, WS & Contracts** | **Dheeraj Mittal** | **Completed & Merged to `main`** | `backend/` · `docs/contracts.md` |
| **Hardware Rig & ESP32 Telemetry** | Satya | In Progress | `feat/hardware-esp32` |
| **Queueing Theory & Forecasting Models** | Sidharth | In Progress | `feat/math-models` → `backend/app/services/analytics_interface.py` |
| **Student PWA, Admin Dashboard & 4-Venue Simulator** | Zinnia | In Progress | `feat/pwa-simulator` |

---

## What Has Been Built & Verified (Backend Core — Dheeraj)

The entire Layer 2 & core Layer 3 backend infrastructure is production-structured, container-ready, audited, and live on `main`:

### 1. Architecture & Engineering Features
* **Frozen v1 Interface Contracts (`docs/contracts.md`):** Locked REST, WebSocket, authentication, error-code, and Python analytics contracts enabling parallel remote development across all 4 team members.
* **Dual-State PostgreSQL 16 Schema (`alembic/versions/0001_initial.py`):**
  * `venues` (5 seeded venues: physical `demo_doorway` with `is_simulated=false` + 4 virtual venues `mess`, `gym`, `foodys`, `academic_block` with `is_simulated=true`).
  * `raw_crossing_events` — immutable append-only audit log guarded by a DB-level `BEFORE UPDATE OR DELETE` trigger (`trg_raw_events_append_only`) and `UNIQUE(event_id)`.
  * `venue_live_state` — low-latency live occupancy state per venue (`raw_occupancy`, `kalman_occupancy`, `kalman_variance_p`, `version`, `business_date`, `last_event_ts`).
  * `venue_5min_rollups` — deterministic 5-minute buckets (`entries`, `exits`, `net_delta`, `arrival_rate_lambda`) for time-series forecasting.
  * `api_clients` & `daily_reset_log` — SHA-256 hashed API keys and idempotent daily drift audit logs.
* **Idempotent Ingestion & Out-of-Order Replay Safety:**
  * `POST /api/v1/events` (`202` accepted / `200` duplicate) and `POST /api/v1/events/batch` (up to 500 events, partial-success reporting, `413` above limit).
  * Acquires `SELECT ... FROM venue_live_state FOR UPDATE` in SQL `ORDER BY venue_id ASC` before immutable insert so concurrent retries and shuffled ESP32 offline-buffer flushes never deadlock or double-count.
  * Rejects naive timestamps (`422`) and enforces a `[now - 72h, now + 30s]` replay window.
* **1D Kalman Drift Filter & IST Midnight Auto-Reset:**
  * Pure 1D Kalman filter (`app/services/kalman.py`) with configurable `Q`, `R`, `P0`, and reduced-trust `R_late` correction for late same-day offline batches.
  * Keeps `raw_occupancy` unclamped so sensor drift remains observable while clamping `kalman_occupancy >= 0` with half-up rounding (`math.floor(x + 0.5)`) matching JavaScript `Math.round`.
  * Idempotent `Asia/Kolkata` midnight rollover with exponential retry backoff, startup missed-midnight catch-up, and automatic in-transaction rollover safety during ingestion.
* **Real-Time WebSockets & Read APIs:**
  * `WS /ws/live` with subscribe-before-snapshot safety, initial full snapshot, coalesced post-commit `delta` updates, per-venue `version` ordering (dropping stale out-of-order deltas), monotonic global `seq`, and 15s `heartbeat`.
  * `GET /api/v1/venues/live` and `GET /api/v1/venues/{venue_id}/rollups?start=&end=&fill_gaps=true` (exposing computed `cumulative_occupancy` and gap-filled 5-minute series).
  * `GET /health/live` and `GET /health/ready` healthcheck probes + configurable `CORS_ORIGINS`.
* **Non-Blocking Analytics Plug-in Interface (`app/services/analytics_interface.py`):**
  * Clean `WaitTimeEstimator` and `Forecaster` Python Protocols loaded dynamically via `ANALYTICS_PROVIDER="pkg.module:register"` without editing any router.
  * Runs providers off the event loop via `asyncio.to_thread` with a `250 ms` timeout budget (`ANALYTICS_TIMEOUT_MS`), per-5-minute bucket caching, and fail-safe degradation to `null` on errors/timeouts.
* **Security & Key Provisioning (`scripts/create_api_key.py`):**
  * SHA-256 hashed `X-API-Key` validation (plaintext never stored), strict hardware device/venue binding (`401`/`403`), simulator restriction to simulated venues, and 60s throttling on `touch_last_used` to prevent row-lock serialization.

### 2. Verification & Benchmark Results

All checks pass on `main` (commit `37cebf0`):

| Gate | Command | Result |
| :--- | :--- | :--- |
| **Linting** | `ruff check .` | **PASS** — 0 issues |
| **Static Typing** | `mypy app --strict` | **PASS** — 0 issues across 40 source files |
| **Unit & Integration Tests** | `pytest -q --cov=app --cov-fail-under=85` | **PASS** — **61/61 passed** in 10.43s (**94.39% coverage**) |
| **Container Stack** | `docker compose up -d --build --wait` | **PASS** — `db`, `migrate`, and `api` healthy |
| **Live End-to-End Smoke Test** | `python scripts/smoke_test_stream.py --duration 30` | **PASS** — **91/91 WS deltas matched**, **p50 = 71.20 ms · p95 = 115.61 ms · max = 145.42 ms** (`< 2000 ms` target), 21 duplicates ignored, 5 late batch events reconciled |

---

## API Endpoints Summary

Full request/response schemas and WebSocket message formats are locked in **[`docs/contracts.md`](docs/contracts.md)**.

| Method & Path | Auth | Purpose |
| :--- | :--- | :--- |
| `POST /api/v1/events` | `X-API-Key` | Ingest a single directional crossing (`IN`/`OUT`) |
| `POST /api/v1/events/batch` | `X-API-Key` | Flush up to 500 offline-buffered crossings |
| `GET /api/v1/venues/live` | Public | Live occupancy, Kalman state, status, and analytics for all 5 venues |
| `GET /api/v1/venues/{venue_id}/rollups` | Public | 5-minute historical buckets (`net_delta`, `arrival_rate_lambda`, `cumulative_occupancy`) |
| `WS /ws/live` | Public | Initial snapshot + sub-second versioned live deltas + 15s heartbeat |
| `GET /health/live` · `/health/ready` | Public | Liveness and PostgreSQL readiness probes |

Interactive OpenAPI docs are available locally at `http://localhost:8000/docs` once running.

---

## Quick Start (Run Backend Locally)

**Prerequisites:** Docker Desktop (running) and Git.

```bash
# 1. Clone and enter backend
git clone [https://github.com/dheeraj-2026/vit-smart-crowd.git](https://github.com/dheeraj-2026/vit-smart-crowd.git)
cd vit-smart-crowd/backend

# 2. Create local environment file (never commit .env)
cp .env.example .env

# 3. Start PostgreSQL, run Alembic migrations, and launch FastAPI
docker compose up -d --build --wait

# 4. Verify the stack is ready
curl -fsS http://localhost:8000/health/ready
