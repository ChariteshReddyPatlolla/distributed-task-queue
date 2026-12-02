"""Locust load test for the FluxDistribute job-submission API (`POST /v1/jobs`).

Simulates multiple unique API clients submitting jobs concurrently and tracks:
- Successful enqueues (`2xx`)
- Rate-limited responses (`429`)
- Real server errors (`5xx`), plus connection/timeout errors and unexpected `4xx`
"""

from __future__ import annotations

import itertools
import json
import os
import random
import threading
import uuid
from collections import Counter
from typing import Dict, List

from locust import FastHttpUser, between, events, task

DEFAULT_API_KEYS: List[str] = ["dev-key-1", "bench-key-1", "test-key-1"]

_api_keys_env = os.getenv("LOCUST_API_KEYS", "")
API_KEYS: List[str] = [
    k.strip() for k in _api_keys_env.split(",") if k.strip()
] or DEFAULT_API_KEYS

_client_cycle = itertools.cycle(API_KEYS)
_cycle_lock = threading.Lock()
_status_lock = threading.Lock()
_status_counts: Counter[str] = Counter()


def _next_api_key() -> str:
    with _cycle_lock:
        return next(_client_cycle)


def _record_bucket(bucket: str) -> None:
    with _status_lock:
        _status_counts[bucket] += 1


@events.test_start.add_listener
def _on_test_start(environment, **kwargs) -> None:
    with _status_lock:
        _status_counts.clear()


@events.quitting.add_listener
def _on_quitting(environment, **kwargs) -> None:
    with _status_lock:
        counts = dict(_status_counts)
    total = sum(counts.values())
    if total == 0:
        return

    summary: Dict[str, object] = {
        "total_requests": total,
        "counts": counts,
        "rates_pct": {
            k: round((v / total) * 100.0, 2) for k, v in sorted(counts.items())
        },
    }
    print(f"\n[STATUS_BREAKDOWN] {json.dumps(summary)}")


class FluxDistributeClient(FastHttpUser):
    """Simulates a unique API client submitting asynchronous jobs to POST /v1/jobs."""

    wait_time = between(0.1, 0.3)
    connection_timeout = 10.0
    network_timeout = 15.0

    def on_start(self) -> None:
        self.api_key = _next_api_key()
        self.client_tag = f"{self.api_key}-{uuid.uuid4().hex[:6]}"
        self.headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-API-Key": self.api_key,
        }

    def _submit_job(self, payload: Dict[str, object]) -> None:
        with self.client.post(
            "/v1/jobs",
            json=payload,
            headers=self.headers,
            catch_response=True,
            name="POST /v1/jobs",
        ) as response:
            code = getattr(response, "status_code", 0) or 0
            if 200 <= code < 300:
                response.request_meta["name"] = "POST /v1/jobs [2xx]"
                response.success()
                _record_bucket("2xx")
            elif code == 429:
                response.request_meta["name"] = "POST /v1/jobs [429]"
                response.success()
                _record_bucket("429")
            elif 500 <= code < 600:
                response.request_meta["name"] = "POST /v1/jobs [5xx]"
                response.failure(f"Server error HTTP {code}")
                _record_bucket("5xx")
            elif code == 0:
                response.request_meta["name"] = "POST /v1/jobs [conn_err]"
                err = getattr(response, "error", None) or "connection/timeout error"
                response.failure(f"Connection error: {err}")
                _record_bucket("conn_err")
            else:
                response.request_meta["name"] = f"POST /v1/jobs [{code}]"
                response.failure(f"Unexpected HTTP {code}")
                _record_bucket("other_4xx")

    @task(3)
    def submit_cpu_hash_job(self) -> None:
        payload = {
            "task_type": "cpu_hash",
            "payload": {
                "iterations": random.choice([500, 1000, 2500]),
                "input": f"{self.client_tag}-{uuid.uuid4().hex[:8]}",
            },
            "priority": random.randint(1, 10),
            "max_retries": 3,
        }
        self._submit_job(payload)

    @task(2)
    def submit_sleep_job(self) -> None:
        payload = {
            "task_type": "sleep",
            "payload": {
                "duration_sec": random.choice([0.05, 0.1, 0.2]),
            },
            "priority": random.randint(1, 10),
            "max_retries": 2,
        }
        self._submit_job(payload)
