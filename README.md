# Crypto Perpetuals Data Pipeline

Python collects five-minute open interest and candlesticks for Binance USDⓈ-M perpetual futures, stores the original responses, and links each normalized observation to its source. A read-only FastAPI interface lets the Observatory inspect a particular collection down to a single market period.

**First live Engine V2 fleet milestone.** On November 26, 2026, one scheduled slot collected **500 open-interest observations and 500 candles across 20 native contracts**. The operator verified the saved response bytes, native values and canonical owner for every period. All 41 HTTP requests returned 200. The writer drained and collection returned to its paused state. This establishes coverage for the selected periods of that slot. Sustained uptime and recurring fleet collection remain future qualifications. [Milestone results and release lineage](docs/engine-v2-milestone.md)

## Try the engine offline

Use Python 3.11 or later on macOS or Linux with Git, SQLite JSON support and the OpenSSL command-line tool. Start in a clean Git checkout. The demo checks the running source revision and tree. The initial dependency installation needs a package index or a local wheelhouse.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python scripts/offline.py test -ra
python scripts/offline.py demo
```

The demo seeds a temporary two-contract store, enrolls the other 18 contracts, executes one synthetic fleet slot against a local HTTP peer, and reads the resulting publication through FastAPI. Its JSON output identifies the environment as `binding-rehearsal` and the data as `synthetic`. The suite creates temporary certificates for a local TLS peer. The runner blocks external DNS and IP traffic, confines database access and writes to a disposable directory, and removes it when finished.

## Architecture

```mermaid
flowchart LR
    S[Finite UTC schedule] --> G[Sealed manifest and admission checks]
    G --> F[Bounded fetch worker]
    F --> H[Provider or synthetic loopback peer]
    H --> R[Original body and SHA-256 receipt]
    R --> W[Single canonical writer]
    W --> C[(Canonical market SQLite)]
    G --> D[(Dispatch SQLite)]
    W -->|Acknowledgement| D
    C --> V[Verify target values and source owners]
    D --> V
    R --> V
    V --> P[Immutable fleet publication]
    P --> A[Read-only FastAPI]
```

SQLite gives this single-host collector atomic observation writes, enforced source references, consistent backups and a portable queryable dataset. One canonical writer keeps overlapping pages from competing for ownership. The raw body and its receipt survive a write interruption, so a stored page can be verified and repaired locally. The dispatch database records the separate facts that work was scheduled, a request was attempted and a write was acknowledged. [Database relationships and execution walkthrough](docs/engine-v2-architecture.md)

| Entry point | Responsibility |
|---|---|
| `crypto_pipeline.parallel.manifest` | The reviewed 2-, 5-, 10- and 20-contract prefixes, native specifications and exact UTC target ranges |
| `parallel.production_binding`, `binding_gates`, `storage_budget` | Finite calendar, predecessor proof, admission, locking, independent storage guards and closure |
| `parallel.engine`, `http_adapter`, `capture`, `writer` | Request accounting, durable response capture, transactional normalization and acknowledgement |
| `storage`, `cycle_migration`, `gaps` | Core schema v4, lifecycle extension v2, monitoring windows and recovery history |
| `parallel.manifest_readback` | Digest-pinned Fleet, contract matrix and individual Period Inspector responses |
| `lab`, `tests` | Synthetic transports, process interruption, concurrent claims, migration and integrity tests |

## Market data semantics

A market period is keyed by exchange, native symbol, dataset, interval and UTC bucket end. The number of contracts, attempted requests and stored observations answer different questions. OI quantity is a point-in-time measurement supplied by the exchange. Candle volume accumulates during the interval. Financial values retain decimal precision and native units. The price of `1000PEPEUSDT` is quoted per native instrument. Its underlying-token multiplier remains unknown. [Units and source timestamps](docs/data-model.md)

The earlier two-contract CLI, manual Bitcoin fundamentals collector and read-only Streamlit dashboard remain available. The dashboard includes the price-change versus OI-change Z-score scanner and Market Timeline. An earlier AWS Lambda and CloudWatch experiment verified Futures API connectivity; the local Engine V2 fleet run used macOS scheduling and SQLite. [Legacy operations](docs/operations.md) · [Streamlit dashboard](docs/dashboard.md) · [Bitcoin fundamentals](docs/coingecko-ingestion.md)

## Release scope and next steps

The public distribution includes the fleet execution and verification code, the native contract specification projection and generated test inputs. Private deployment paths, live receipts, databases, clearance state and backup files stay with the operator. New installations have no production fleet binding. Monitoring and recovery use stored observations, source evidence and recorded outcomes. A provider denial closes admission.

The next collection milestone is a separately approved, time-limited recurring trial. The Observatory can use the published Fleet, matrix and period data contract to compare Daily History navigation designs and extend coverage and recovery inspection. UI implementation is a separate workstream.
