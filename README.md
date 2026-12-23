# Flash ticket sale

Python/FastAPI/PostgreSQL implementation of the attached local architecture plan. PostgreSQL owns inventory: one request claims one ticket row with `FOR UPDATE SKIP LOCKED` inside the same transaction that records the idempotency result, order, and receipt outbox task.

See [the architecture and acceptance plan](docs/architecture.md).

## Run the app

Start Docker Desktop with its Linux engine running. In PowerShell, from this folder:

```powershell
docker compose up --build
```

Then open [http://localhost:8080](http://localhost:8080). The seeded event is `concert-2026`, open immediately, with 10,000 tickets. The API health endpoint is `http://localhost:8080/health`.

To buy one ticket from PowerShell:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:8080/events/concert-2026/purchases" `
  -Headers @{"X-Buyer-ID"="buyer-123"; "Idempotency-Key"="checkout-123-attempt-1"}
```

Repeat a retry with the same buyer ID and idempotency key. The demo accepts one ticket per purchase and uses the supplied buyer header as a stand-in for signed-in identity.

## Run the PostgreSQL integration tests

The test profile runs against PostgreSQL in Docker and creates isolated temporary event IDs:

```powershell
docker compose --profile test run --build --rm test
```

Tests cover 1,000 buyers competing for one ticket, 100 concurrent duplicate requests, idempotency-key conflict, and sold-out replay.

## Run the load test

Start the app first, ensure `concert-2026` has all 10,000 tickets, then in another terminal run:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
locust -f locustfile.py --host http://localhost:8080 --users 10000 --spawn-rate 10000 --run-time 10s --headless --csv flash-sale
```

Locust reports its request statistics and prints the number of distinct confirmed order IDs. The sale window passes only if all 10,000 distinct IDs arrive within three seconds. Run with a fresh database volume or newly provisioned event each time. Load-test results depend on your machine and are not guaranteed by the sample.

## Reset local demo inventory

The database volume persists across restarts. To recreate the empty schema and 10,000-ticket seed for a new local run, use:

```powershell
docker compose down -v
docker compose up --build
```

`down -v` deletes the local PostgreSQL volume and all its data.
