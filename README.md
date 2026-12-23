# Flash-sale inventory

This repository contains the design and a direct PostgreSQL implementation for challenge 2. It has no web application. The purchase script claims one ticket per transaction with `FOR UPDATE SKIP LOCKED`, records idempotency, order, and outbox rows together, and prints the committed result.

Read [DESIGN.md](DESIGN.md) for the system design.
The earlier planning discussion is archived in [chat-history.html](chat-history.html).

## Start PostgreSQL

Start Docker Desktop, then run:

```powershell
docker compose up -d db
```

On a new volume, Compose creates the schema and seeds the open `concert-2026` event with 10,000 available tickets. The database only is containerized; the purchase and verification programs are command-line scripts.

## Install the script dependency

Python 3.12 or newer is needed for the scripts. In PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

The scripts default to the local Compose database. Set `DATABASE_URL` to use another PostgreSQL server.

## Buy one ticket

```powershell
python -m scripts.purchase `
  --event-id concert-2026 `
  --buyer-id buyer-123 `
  --idempotency-key checkout-123-attempt-1
```

Reuse the same buyer ID and key for retries. A successful retry returns the original order and ticket IDs. Use a new key only for a new purchase attempt.

## Verify the no-oversell race

```powershell
python -m scripts.verify_race --buyers 1000
```

This creates a temporary event with one ticket, races the requested number of buyers, verifies exactly one order and sold ticket, prints a JSON report, and deletes the temporary event data.

Check idempotency races, key conflicts, sold-out replay, rolled-back ticket locks, and closed-sale handling:

```powershell
python -m scripts.check_edge_cases
```

## Measure the 10,000-ticket target

Run this only against a fresh `concert-2026` event with exactly 10,000 available tickets:

```powershell
python -m scripts.run_sale --buyers 10000 --connections 40
```

The script reports confirmed distinct orders, elapsed time, latency percentiles, and whether all 10,000 completed within three seconds. It consumes the seeded inventory. To reset this local database and recreate its seed:

```powershell
docker compose down -v
docker compose up -d db
```

`down -v` deletes the local PostgreSQL volume and its data.
