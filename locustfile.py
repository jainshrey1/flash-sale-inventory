"""One purchase per simulated buyer; retry transient failures with the same key."""

from __future__ import annotations

import random
import threading
import uuid

from gevent import sleep
from locust import HttpUser, between, events, task

CONFIRMED_ORDER_IDS: set[str] = set()
_confirmed_lock = threading.Lock()


@events.test_stop.add_listener
def report_distinct_confirmations(environment, **_kwargs):
    print(f"Distinct confirmed order IDs: {len(CONFIRMED_ORDER_IDS)}")


class TicketBuyer(HttpUser):
    wait_time = between(0, 0)

    def on_start(self) -> None:
        self.buyer_id = f"load-{uuid.uuid4().hex}"
        self.idempotency_key = f"purchase-{uuid.uuid4().hex}"

    @task
    def purchase_once(self) -> None:
        headers = {
            "X-Buyer-ID": self.buyer_id,
            "Idempotency-Key": self.idempotency_key,
        }
        for attempt in range(4):
            with self.client.post(
                "/events/concert-2026/purchases",
                headers=headers,
                name="POST /events/{event_id}/purchases",
                catch_response=True,
            ) as response:
                if response.status_code in (200, 201):
                    try:
                        order_id = response.json().get("order_id")
                    except ValueError:
                        response.failure("success response was not JSON")
                    else:
                        if order_id:
                            with _confirmed_lock:
                                CONFIRMED_ORDER_IDS.add(order_id)
                        response.success()
                    break
                if response.status_code == 503 and attempt < 3:
                    response.success()
                    sleep(random.uniform(0.01, 0.05) * (attempt + 1))
                    continue
                if response.status_code == 409:
                    # Sold out is an expected outcome once 10,000 orders exist.
                    response.success()
                else:
                    response.failure(f"unexpected status {response.status_code}")
                break
        self.stop()
