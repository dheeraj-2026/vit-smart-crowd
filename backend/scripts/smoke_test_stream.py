"""End-to-end streaming smoke test for the VIT Smart Crowd backend.

Provisions (or uses supplied) API keys for ``esp32-door-01`` (``demo_doorway``,
hardware) and the 4 simulated venues (``mess``, ``gym``, ``foodys``,
``academic_block``), connects to ``WS /ws/live``, streams live crossings across
all 5 venues, sends an offline-buffer batch flush with duplicates and
out-of-order timestamps, and verifies:

1. WS end-to-end p95 and max latency < ``--max-latency-ms`` (using ``X-Request-ID``).
2. Zero double-counting on single-event and batch duplicates.
3. 5-minute rollups via ``GET /api/v1/venues/{venue_id}/rollups`` match sent events.

Usage:
    python scripts/smoke_test_stream.py --base-url http://localhost:8000 \
        --duration 30 --max-latency-ms 2000
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import os
import sys
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import httpx
import websockets
from sqlalchemy import select, update

# Allow running directly via `python scripts/smoke_test_stream.py` from backend/
BACKEND_ROOT = Path(__file__).resolve().parent.parent
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.core.security import generate_api_key, hash_api_key  # noqa: E402
from app.db.session import create_engine, create_session_factory  # noqa: E402
from app.models.api_client import ApiClient  # noqa: E402
from app.repositories.api_client_repo import create_api_client  # noqa: E402
from app.services.rollup_service import floor_5min  # noqa: E402

HARDWARE_VENUE = "demo_doorway"
HARDWARE_DEVICE = "esp32-door-01"
SIMULATED_VENUES = ("mess", "gym", "foodys", "academic_block")
ALL_VENUES = (HARDWARE_VENUE, *SIMULATED_VENUES)


@dataclass
class SentEventRecord:
    """Tracks a unique accepted event sent during the smoke test."""

    event_id: str
    venue_id: str
    device_id: str
    source: str
    direction: str
    event_ts: datetime


@dataclass
class SmokeMetrics:
    """Collected metrics and latency samples during the smoke test."""

    sent_ts_by_req_id: dict[str, float] = field(default_factory=dict)
    ws_latencies_ms: list[float] = field(default_factory=list)
    ws_latency_samples: list[tuple[str, float]] = field(default_factory=list)
    ws_received_req_ids: set[str] = field(default_factory=set)
    ws_deltas_total: int = 0
    ws_last_seq: int = -1
    ws_seq_monotonic: bool = True
    live_accepted: int = 0
    live_duplicates: int = 0
    batch_accepted: int = 0
    batch_duplicates: int = 0
    batch_late: int = 0


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="End-to-end streaming smoke test for VIT Smart Crowd backend."
    )
    parser.add_argument(
        "--base-url",
        default="http://localhost:8000",
        help="Backend HTTP base URL (default: http://localhost:8000).",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=60.0,
        help="Duration in seconds to stream live crossings (default: 60).",
    )
    parser.add_argument(
        "--max-latency-ms",
        type=float,
        default=2000.0,
        help="Maximum allowed p95 and max WS latency in milliseconds (default: 2000).",
    )
    parser.add_argument(
        "--hardware-key",
        default=os.environ.get("SMOKE_HARDWARE_API_KEY"),
        help="Optional existing hardware X-API-Key for esp32-door-01 / demo_doorway.",
    )
    parser.add_argument(
        "--simulator-key",
        default=os.environ.get("SMOKE_SIMULATOR_API_KEY"),
        help="Optional existing simulator X-API-Key for simulated venues.",
    )
    return parser.parse_args(argv)


def _to_ws_url(base_url: str) -> str:
    parsed = urlparse(base_url)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    netloc = parsed.netloc
    path = parsed.path.rstrip("/")
    return f"{scheme}://{netloc}{path}/ws/live"


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return sorted_values[lo]
    weight = rank - lo
    return sorted_values[lo] * (1.0 - weight) + sorted_values[hi] * weight


async def _provision_keys(
    hardware_key: str | None,
    simulator_key: str | None,
) -> tuple[str, str]:
    """Return (hardware_key, simulator_key), provisioning any missing ones in PostgreSQL."""
    if hardware_key and simulator_key:
        return hardware_key, simulator_key

    engine = create_engine()
    session_factory = create_session_factory(engine)
    try:
        async with session_factory() as session:
            if not hardware_key:
                hardware_key = generate_api_key(prefix="hw_smoke")
                new_hash = hash_api_key(hardware_key)
                existing_hw = (
                    await session.execute(
                        select(ApiClient).where(ApiClient.device_id == HARDWARE_DEVICE)
                    )
                ).scalar_one_or_none()
                if existing_hw is not None:
                    await session.execute(
                        update(ApiClient)
                        .where(ApiClient.id == existing_hw.id)
                        .values(
                            key_hash=new_hash,
                            source="hardware",
                            venue_id=HARDWARE_VENUE,
                            is_active=True,
                        )
                    )
                else:
                    await create_api_client(
                        session,
                        key_hash=new_hash,
                        source="hardware",
                        device_id=HARDWARE_DEVICE,
                        venue_id=HARDWARE_VENUE,
                    )
            if not simulator_key:
                simulator_key = generate_api_key(prefix="sim_smoke")
                await create_api_client(
                    session,
                    key_hash=hash_api_key(simulator_key),
                    source="simulator",
                    device_id=None,
                    venue_id=None,
                )
            await session.commit()
    finally:
        await engine.dispose()

    assert hardware_key is not None and simulator_key is not None
    return hardware_key, simulator_key


async def _fetch_live_raw_occupancy(client: httpx.AsyncClient) -> dict[str, int]:
    resp = await client.get("/api/v1/venues/live")
    resp.raise_for_status()
    data = resp.json()
    return {v["venue_id"]: int(v["raw_occupancy"]) for v in data["venues"]}


async def _fetch_rollup_buckets(
    client: httpx.AsyncClient,
    venue_id: str,
    start: datetime,
    end: datetime,
) -> dict[datetime, dict[str, Any]]:
    resp = await client.get(
        f"/api/v1/venues/{venue_id}/rollups",
        params={
            "start": start.isoformat(),
            "end": end.isoformat(),
            "fill_gaps": "true",
        },
    )
    resp.raise_for_status()
    payload = resp.json()
    buckets: dict[datetime, dict[str, Any]] = {}
    for bucket in payload["buckets"]:
        b_start = datetime.fromisoformat(bucket["bucket_start"].replace("Z", "+00:00")).astimezone(
            UTC
        )
        buckets[b_start] = bucket
    return buckets


async def run_smoke_test(args: argparse.Namespace) -> int:
    base_url = args.base_url.rstrip("/")
    ws_url = _to_ws_url(base_url)
    duration = max(1.0, float(args.duration))
    max_latency_ms = float(args.max_latency_ms)

    print(f"[smoke] Target: {base_url} | duration={duration:.1f}s | max_latency={max_latency_ms}ms")

    hw_key, sim_key = await _provision_keys(args.hardware_key, args.simulator_key)
    print("[smoke] API keys ready (hardware esp32-door-01 + simulator)")

    metrics = SmokeMetrics()
    unique_events: list[SentEventRecord] = []
    expected_req_ids: set[str] = set()

    async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as client:
        # 1. Readiness check
        ready_resp = await client.get("/health/ready")
        if ready_resp.status_code != 200:
            print(f"[FAIL] /health/ready returned {ready_resp.status_code}: {ready_resp.text}")
            return 1
        print("[smoke] /health/ready -> 200 OK")

        # 1b. IST midnight boundary check (batch backfill offsets go up to -7 minutes)
        ist_tz = ZoneInfo("Asia/Kolkata")
        now_ist = datetime.now(UTC).astimezone(ist_tz)
        ist_day_start_utc = datetime.combine(now_ist.date(), dt_time.min, tzinfo=ist_tz).astimezone(
            UTC
        )
        near_ist_midnight = (datetime.now(UTC) - ist_day_start_utc) < timedelta(minutes=8)
        if near_ist_midnight:
            print(
                "[WARN] Running within 8 minutes after IST midnight; clamping batch backfill "
                "timestamps to current IST business day to avoid previous-day classification."
            )

        # 1c. 1-event warm-up before baseline/latency measurement to prime DB pool & statements
        warmup_resp = await client.post(
            "/api/v1/events",
            json={
                "event_id": str(uuid.uuid4()),
                "venue_id": HARDWARE_VENUE,
                "device_id": HARDWARE_DEVICE,
                "source": "hardware",
                "direction": "IN",
                "event_ts": datetime.now(UTC).isoformat(),
                "seq": 0,
                "buffered": False,
            },
            headers={"X-API-Key": hw_key, "X-Request-ID": f"smoke-warmup-{uuid.uuid4().hex[:8]}"},
        )
        if warmup_resp.status_code != 202:
            print(
                f"[FAIL] Warm-up POST /api/v1/events returned "
                f"{warmup_resp.status_code}: {warmup_resp.text}"
            )
            return 1
        print("[smoke] 1-event warm-up complete")

        # 2. Baseline live state and rollups (so repeated runs against persistent DB stay exact)
        test_start_utc = datetime.now(UTC)
        rollup_window_start = floor_5min(test_start_utc - timedelta(minutes=15))
        rollup_window_end = floor_5min(test_start_utc + timedelta(minutes=15))

        baseline_raw = await _fetch_live_raw_occupancy(client)
        for v in ALL_VENUES:
            if v not in baseline_raw:
                print(f"[FAIL] Missing seeded venue in /api/v1/venues/live: {v}")
                return 1

        baseline_rollups: dict[str, dict[datetime, dict[str, Any]]] = {}
        for v in ALL_VENUES:
            baseline_rollups[v] = await _fetch_rollup_buckets(
                client, v, rollup_window_start, rollup_window_end
            )

        # 3. Connect WS /ws/live and verify snapshot
        stop_ws = asyncio.Event()
        all_deltas_received = asyncio.Event()
        sending_done = False

        async with websockets.connect(ws_url, open_timeout=10.0) as ws:
            raw_snapshot = await asyncio.wait_for(ws.recv(), timeout=5.0)
            snapshot = json.loads(raw_snapshot)
            if snapshot.get("type") != "snapshot":
                print(f"[FAIL] Expected initial WS snapshot, got: {snapshot.get('type')}")
                return 1
            snapshot_venues = {v["venue_id"] for v in snapshot.get("venues", [])}
            if not set(ALL_VENUES).issubset(snapshot_venues):
                print(f"[FAIL] Snapshot missing venues: {set(ALL_VENUES) - snapshot_venues}")
                return 1
            metrics.ws_last_seq = int(snapshot["seq"])
            print(f"[smoke] WS connected (snapshot seq={metrics.ws_last_seq}, 5 venues present)")

            async def _ws_reader() -> None:
                while not stop_ws.is_set():
                    try:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=0.5)
                    except TimeoutError:
                        continue
                    except websockets.ConnectionClosed:
                        break
                    recv_ts = time.perf_counter()
                    msg = json.loads(raw_msg)
                    msg_type = msg.get("type")
                    seq = msg.get("seq")
                    if isinstance(seq, int):
                        if msg_type == "delta" and seq <= metrics.ws_last_seq:
                            metrics.ws_seq_monotonic = False
                        if seq > metrics.ws_last_seq:
                            metrics.ws_last_seq = seq
                    if msg_type == "delta":
                        metrics.ws_deltas_total += 1
                        req_id = msg.get("request_id")
                        if isinstance(req_id, str) and req_id in metrics.sent_ts_by_req_id:
                            latency_ms = (recv_ts - metrics.sent_ts_by_req_id[req_id]) * 1000.0
                            metrics.ws_latencies_ms.append(latency_ms)
                            metrics.ws_latency_samples.append((req_id, latency_ms))
                            metrics.ws_received_req_ids.add(req_id)
                            if sending_done and len(metrics.ws_received_req_ids) >= len(
                                expected_req_ids
                            ):
                                all_deltas_received.set()

            reader_task = asyncio.create_task(_ws_reader())

            try:
                # 4. Stream live crossings across all 5 venues for `duration` seconds
                stream_deadline = time.monotonic() + duration
                seq_counter = 1
                step_idx = 0

                while time.monotonic() < stream_deadline or step_idx < len(ALL_VENUES) * 2:
                    venue_id = ALL_VENUES[step_idx % len(ALL_VENUES)]
                    is_hw = venue_id == HARDWARE_VENUE
                    device_id = HARDWARE_DEVICE if is_hw else f"sim-{venue_id.replace('_', '-')}"
                    source = "hardware" if is_hw else "simulator"
                    api_key = hw_key if is_hw else sim_key
                    direction = "OUT" if step_idx % 4 == 3 else "IN"

                    event_id = str(uuid.uuid4())
                    event_ts = datetime.now(UTC)
                    req_id = f"smoke-live-{step_idx}-{uuid.uuid4().hex[:8]}"

                    payload = {
                        "event_id": event_id,
                        "venue_id": venue_id,
                        "device_id": device_id,
                        "source": source,
                        "direction": direction,
                        "event_ts": event_ts.isoformat(),
                        "seq": seq_counter,
                        "buffered": False,
                    }

                    metrics.sent_ts_by_req_id[req_id] = time.perf_counter()
                    expected_req_ids.add(req_id)
                    resp = await client.post(
                        "/api/v1/events",
                        json=payload,
                        headers={"X-API-Key": api_key, "X-Request-ID": req_id},
                    )
                    if resp.status_code != 202:
                        print(
                            f"[FAIL] POST /api/v1/events expected 202, "
                            f"got {resp.status_code}: {resp.text}"
                        )
                        return 1
                    body = resp.json()
                    if body.get("status") != "accepted":
                        print(f"[FAIL] Expected accepted status, got: {body}")
                        return 1

                    metrics.live_accepted += 1
                    unique_events.append(
                        SentEventRecord(
                            event_id=event_id,
                            venue_id=venue_id,
                            device_id=device_id,
                            source=source,
                            direction=direction,
                            event_ts=event_ts,
                        )
                    )

                    # Periodically test single-event duplicate idempotency
                    if step_idx % 5 == 0:
                        dup_resp = await client.post(
                            "/api/v1/events",
                            json=payload,
                            headers={"X-API-Key": api_key},
                        )
                        is_dup = (
                            dup_resp.status_code == 200
                            and dup_resp.json().get("status") == "duplicate"
                        )
                        if not is_dup:
                            print(
                                f"[FAIL] Duplicate single event expected 200 duplicate, "
                                f"got {dup_resp.status_code}: {dup_resp.text}"
                            )
                            return 1
                        metrics.live_duplicates += 1

                    seq_counter += 1
                    step_idx += 1

                    remaining = stream_deadline - time.monotonic()
                    if remaining > 0:
                        await asyncio.sleep(min(0.25, remaining))

                print(
                    f"[smoke] Live stream complete: accepted={metrics.live_accepted}, "
                    f"duplicates={metrics.live_duplicates}"
                )

                # 5. Offline-buffer batch flush with duplicates + out-of-order timestamps
                now_utc = datetime.now(UTC)
                hw_prior = next(e for e in unique_events if e.venue_id == HARDWARE_VENUE)
                sim_prior = next(e for e in unique_events if e.venue_id == "mess")

                def _same_ist_day_late_ts(minutes_ago: int) -> datetime:
                    candidate = now_utc - timedelta(minutes=minutes_ago)
                    if candidate < ist_day_start_utc:
                        # Clamp inside current IST day while staying earlier than latest live event
                        return ist_day_start_utc + timedelta(seconds=max(1, 10 - minutes_ago))
                    return candidate

                # Hardware batch: 3 out-of-order new events + 1 replay of prior + 1 intra-batch dup
                hw_new_1 = SentEventRecord(
                    event_id=str(uuid.uuid4()),
                    venue_id=HARDWARE_VENUE,
                    device_id=HARDWARE_DEVICE,
                    source="hardware",
                    direction="IN",
                    event_ts=_same_ist_day_late_ts(2),
                )
                hw_new_2 = SentEventRecord(
                    event_id=str(uuid.uuid4()),
                    venue_id=HARDWARE_VENUE,
                    device_id=HARDWARE_DEVICE,
                    source="hardware",
                    direction="IN",
                    event_ts=_same_ist_day_late_ts(7),
                )
                hw_new_3 = SentEventRecord(
                    event_id=str(uuid.uuid4()),
                    venue_id=HARDWARE_VENUE,
                    device_id=HARDWARE_DEVICE,
                    source="hardware",
                    direction="OUT",
                    event_ts=_same_ist_day_late_ts(4),
                )
                hw_batch_events = [
                    hw_new_1,
                    hw_new_2,
                    hw_new_3,
                    hw_prior,  # duplicate of earlier live event
                    hw_new_2,  # intra-batch duplicate
                ]
                hw_batch_req_id = f"smoke-batch-hw-{uuid.uuid4().hex[:8]}"
                metrics.sent_ts_by_req_id[hw_batch_req_id] = time.perf_counter()
                expected_req_ids.add(hw_batch_req_id)

                hw_batch_resp = await client.post(
                    "/api/v1/events/batch",
                    json={
                        "device_id": HARDWARE_DEVICE,
                        "source": "hardware",
                        "events": [
                            {
                                "event_id": e.event_id,
                                "venue_id": e.venue_id,
                                "device_id": e.device_id,
                                "source": e.source,
                                "direction": e.direction,
                                "event_ts": e.event_ts.isoformat(),
                                "buffered": True,
                            }
                            for e in hw_batch_events
                        ],
                    },
                    headers={"X-API-Key": hw_key, "X-Request-ID": hw_batch_req_id},
                )
                if hw_batch_resp.status_code != 202:
                    print(
                        f"[FAIL] Hardware batch returned "
                        f"{hw_batch_resp.status_code}: {hw_batch_resp.text}"
                    )
                    return 1
                hw_bdata = hw_batch_resp.json()
                if (
                    hw_bdata["accepted"] != 3
                    or hw_bdata["duplicates"] != 2
                    or hw_bdata["late"] != 3
                    or hw_bdata["rejected"] != []
                ):
                    print(f"[FAIL] Unexpected hardware batch summary: {hw_bdata}")
                    return 1

                unique_events.extend([hw_new_1, hw_new_2, hw_new_3])
                metrics.batch_accepted += hw_bdata["accepted"]
                metrics.batch_duplicates += hw_bdata["duplicates"]
                metrics.batch_late += hw_bdata["late"]

                # Simulator batch for `mess`: 2 out-of-order new events + 1 prior dup
                sim_new_1 = SentEventRecord(
                    event_id=str(uuid.uuid4()),
                    venue_id="mess",
                    device_id="sim-mess",
                    source="simulator",
                    direction="IN",
                    event_ts=_same_ist_day_late_ts(6),
                )
                sim_new_2 = SentEventRecord(
                    event_id=str(uuid.uuid4()),
                    venue_id="mess",
                    device_id="sim-mess",
                    source="simulator",
                    direction="OUT",
                    event_ts=_same_ist_day_late_ts(3),
                )
                sim_batch_req_id = f"smoke-batch-sim-{uuid.uuid4().hex[:8]}"
                metrics.sent_ts_by_req_id[sim_batch_req_id] = time.perf_counter()
                expected_req_ids.add(sim_batch_req_id)

                sim_batch_resp = await client.post(
                    "/api/v1/events/batch",
                    json={
                        "device_id": "sim-mess",
                        "source": "simulator",
                        "events": [
                            {
                                "event_id": e.event_id,
                                "venue_id": e.venue_id,
                                "device_id": e.device_id,
                                "source": e.source,
                                "direction": e.direction,
                                "event_ts": e.event_ts.isoformat(),
                                "buffered": True,
                            }
                            for e in (sim_new_1, sim_new_2, sim_prior)
                        ],
                    },
                    headers={"X-API-Key": sim_key, "X-Request-ID": sim_batch_req_id},
                )
                if sim_batch_resp.status_code != 202:
                    print(
                        f"[FAIL] Simulator batch returned "
                        f"{sim_batch_resp.status_code}: {sim_batch_resp.text}"
                    )
                    return 1
                sim_bdata = sim_batch_resp.json()
                if (
                    sim_bdata["accepted"] != 2
                    or sim_bdata["duplicates"] != 1
                    or sim_bdata["late"] != 2
                    or sim_bdata["rejected"] != []
                ):
                    print(f"[FAIL] Unexpected simulator batch summary: {sim_bdata}")
                    return 1

                unique_events.extend([sim_new_1, sim_new_2])
                metrics.batch_accepted += sim_bdata["accepted"]
                metrics.batch_duplicates += sim_bdata["duplicates"]
                metrics.batch_late += sim_bdata["late"]

                print(
                    f"[smoke] Batch flush complete: accepted={metrics.batch_accepted}, "
                    f"duplicates={metrics.batch_duplicates}, late={metrics.batch_late}"
                )

                # Wait for all expected WS deltas to arrive (bounded by max_latency_ms + 1s)
                sending_done = True
                if len(metrics.ws_received_req_ids) >= len(expected_req_ids):
                    all_deltas_received.set()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        all_deltas_received.wait(),
                        timeout=(max_latency_ms / 1000.0) + 1.0,
                    )
            finally:
                stop_ws.set()
                await asyncio.gather(reader_task, return_exceptions=True)

        # 6. Verify WS latency & delivery assertions
        failures: list[str] = []
        missing_req_ids = expected_req_ids - metrics.ws_received_req_ids
        if missing_req_ids:
            failures.append(
                f"Missed {len(missing_req_ids)}/{len(expected_req_ids)} WS deltas by request_id"
            )
        if not metrics.ws_seq_monotonic:
            failures.append("WS delta seq was not strictly monotonic")

        sorted_latencies = sorted(metrics.ws_latencies_ms)
        p50_ms = _percentile(sorted_latencies, 50.0)
        p95_ms = _percentile(sorted_latencies, 95.0)
        max_ms = sorted_latencies[-1] if sorted_latencies else float("inf")

        if p95_ms >= max_latency_ms:
            failures.append(f"WS p95 latency {p95_ms:.1f}ms >= {max_latency_ms:.1f}ms")
        if max_ms >= max_latency_ms:
            failures.append(f"WS max latency {max_ms:.1f}ms >= {max_latency_ms:.1f}ms")

        # 7. Verify zero double-counting via GET /api/v1/venues/live
        expected_delta_by_venue: dict[str, int] = defaultdict(int)
        expected_buckets: dict[str, dict[datetime, list[int]]] = defaultdict(
            lambda: defaultdict(lambda: [0, 0])  # [entries, exits]
        )
        for ev in unique_events:
            delta = 1 if ev.direction == "IN" else -1
            expected_delta_by_venue[ev.venue_id] += delta
            b_start = floor_5min(ev.event_ts)
            if ev.direction == "IN":
                expected_buckets[ev.venue_id][b_start][0] += 1
            else:
                expected_buckets[ev.venue_id][b_start][1] += 1

        final_raw = await _fetch_live_raw_occupancy(client)
        for venue_id in ALL_VENUES:
            actual_diff = final_raw[venue_id] - baseline_raw[venue_id]
            expected_diff = expected_delta_by_venue[venue_id]
            if actual_diff != expected_diff:
                failures.append(
                    f"Double-count/drift on {venue_id}: "
                    f"actual_diff={actual_diff} != expected_diff={expected_diff}"
                )

        # 8. Verify 5-minute rollups match sent unique events across all 5 venues
        final_window_end = floor_5min(datetime.now(UTC) + timedelta(minutes=10))
        if final_window_end > rollup_window_end:
            rollup_window_end = final_window_end

        for venue_id in ALL_VENUES:
            final_buckets = await _fetch_rollup_buckets(
                client, venue_id, rollup_window_start, rollup_window_end
            )
            # Check gap-free cumulative_occupancy consistency
            running = 0
            for b_start in sorted(final_buckets):
                b = final_buckets[b_start]
                running += int(b["net_delta"])
                if int(b["cumulative_occupancy"]) != running:
                    failures.append(
                        f"Rollup cumulative_occupancy mismatch on {venue_id} "
                        f"at {b_start.isoformat()}"
                    )
                    break

            for b_start, (exp_in, exp_out) in expected_buckets[venue_id].items():
                default_bucket = {"entries": 0, "exits": 0, "net_delta": 0}
                base_b = baseline_rollups[venue_id].get(b_start, default_bucket)
                fin_b = final_buckets.get(b_start)
                if fin_b is None:
                    failures.append(f"Missing rollup bucket {venue_id} @ {b_start.isoformat()}")
                    continue
                got_in = int(fin_b["entries"]) - int(base_b["entries"])
                got_out = int(fin_b["exits"]) - int(base_b["exits"])
                got_net = int(fin_b["net_delta"]) - int(base_b["net_delta"])
                if got_in != exp_in or got_out != exp_out or got_net != (exp_in - exp_out):
                    failures.append(
                        f"Rollup mismatch on {venue_id} @ {b_start.isoformat()}: "
                        f"got=(in={got_in}, out={got_out}, net={got_net}) "
                        f"expected=(in={exp_in}, out={exp_out}, net={exp_in - exp_out})"
                    )

        print("-" * 64)
        print(
            f"WS Deltas Matched : {len(metrics.ws_received_req_ids)}/{len(expected_req_ids)} "
            f"(total deltas={metrics.ws_deltas_total})"
        )
        print(
            f"WS Latency (ms)   : p50={p50_ms:.2f} | p95={p95_ms:.2f} | "
            f"max={max_ms:.2f} (limit < {max_latency_ms:.0f})"
        )
        slowest_top3 = sorted(
            metrics.ws_latency_samples, key=lambda item: item[1], reverse=True
        )[:3]
        if slowest_top3:
            slowest_fmt = ", ".join(f"{rid}={lat:.2f}ms" for rid, lat in slowest_top3)
            print(f"Top 3 Slowest WS  : {slowest_fmt}")
        print(
            f"Events Accepted   : live={metrics.live_accepted} + batch={metrics.batch_accepted} "
            f"(unique={len(unique_events)})"
        )
        print(
            f"Duplicates Ignored: live={metrics.live_duplicates} + batch={metrics.batch_duplicates}"
        )
        print(f"Batch Late Events : {metrics.batch_late}")
        print("-" * 64)

        if failures:
            print("[FAIL] Smoke test failed:")
            for err in failures:
                print(f"  - {err}")
            return 1

        print("[PASS] All end-to-end streaming, latency, idempotency, and rollup checks passed!")
        return 0


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    return asyncio.run(run_smoke_test(args))


if __name__ == "__main__":
    raise SystemExit(main())
