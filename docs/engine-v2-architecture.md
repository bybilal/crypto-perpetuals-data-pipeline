# Engine V2 architecture and storage

A slot identifies a finite set of market periods before the first request. Its manifest binds the roster, UTC calendar time, source revision and tree. The binding admits a tick once after checking the operator controls, shared collector lock, predecessor evidence, request budget and free space. The 20-contract path uses a single fetch worker and one canonical writer. Earlier concurrency experiments are independent of that live configuration.

## From HTTP response to owned observation

1. Reserve a physical request against the slot, symbol and dataset. Recheck the stop state at the transport boundary. OI and candle requests use separate routes and the exact target ranges. A verified shared metadata source can satisfy the metadata task within its freshness window.
2. Stage the response bytes and receipt. Bound the response length, preserve its retrieval time and verify the SHA-256. An incomplete response and a malformed page have explicit outcomes.
3. Normalize each member. Store the source, canonical row, run/source link and idempotent commit marker in a SQLite transaction. A matching repeat retains its first owner. A conflicting repeat retains evidence of both values and never replaces the owner.
4. Acknowledge the canonical transaction in the dispatch ledger. A failure between commit and acknowledgement is distinguishable from a missing commit. Local repair can verify the marker or index a preserved capture. An uncertain claim requires review before further admissions.
5. Read back the requested keys, indexed files, receipts and canonical owners. An immutable publication records both ready and unresolved periods. The published SHA-256 identifies the exact document the API returns.

## Relational map

The following edges are database-enforced foreign keys. Some child keys are nullable. A source link refers to either a market response or a metadata response.

```mermaid
erDiagram
    exchanges ||--o{ assets : lists
    exchanges ||--o{ contracts : lists
    assets ||--o{ contracts : base_quote_or_margin
    pipeline_runs ||--o{ run_sources : links
    raw_files |o--o{ run_sources : market_source
    metadata_sources |o--o{ run_sources : metadata_source
    metadata_sources ||--o{ contracts : supports
    raw_files ||--o{ oi_observations : owns
    raw_files ||--o{ price_candles : owns
    raw_files |o--o{ v2_capture_commits : market_page
    metadata_sources |o--o{ v2_capture_commits : metadata_page
    monitoring_windows ||--o{ observation_gaps : scopes
    raw_files |o--o{ observation_gaps : recovered_from
    collection_cycles ||--o{ collection_run_links : lineage
    pipeline_runs ||--o{ collection_run_links : execution
    collection_cycles ||--o{ collection_captures : saves
    raw_files |o--o{ collection_captures : indexed_as
    bound_windows ||--o{ bound_schedule : schedules
    manifest_slots ||--o{ manifest_wires : reserves
    operations ||--o{ tasks : owns
    tasks ||--o{ attempts : admits
    attempts ||--o{ members : returns
```

| Database | Tables or keys | Role |
|---|---|---|
| Canonical market database | `contracts`, `metadata_sources`, `raw_files`, `oi_observations`, `price_candles` | Native identity, original sources and their market rows. OI primary key is (symbol, source_timestamp_ms). Candle primary key is (symbol, open_ms). |
| Same canonical database | `pipeline_runs`, `run_sources`, lifecycle tables, `monitoring_windows`, `observation_gaps`, `v2_capture_commits` | Execution and source links, expected periods and original detection/recovery history. The commit marker identifies the exact attempt, original indexed source and each member's disposition. |
| Dispatch ledger | `bound_windows`, `bound_schedule`, `manifest_slots`, `manifest_wires`, `operations`, `tasks`, `attempts`, `members`, `events`, `manifest_publications` | The approved calendar, claims, quotas, physical admissions, capture and write outcomes, and digest-keyed read models |
| One-slot ledger | `slot`, `prechecks`, `wires` | Historical two-contract predecessor proof checked at admission. It has a separate token namespace. |

A scheduled token joins the bound schedule, slot, publication and operation ID in application code. A dispatch attempt ID joins its wire reservation, response receipt and canonical commit marker. SQLite does not enforce cross-file foreign keys. The writer and readback verifier compare the identifiers, source bytes, stored native values and ownership explicitly. [Canonical schema](../src/crypto_pipeline/storage/schema.py) · [Run and gap schema](../src/crypto_pipeline/storage/lineage.py) · [Dispatch schema](../src/crypto_pipeline/parallel/journal.py)

## Time, gaps and recovery

All storage times are UTC epoch milliseconds. OI uses the provider observation timestamp. A five-minute candle's bucket end is open time plus 300,000 ms. Its inclusive exchange close is one millisecond earlier. A slot targets 25 boundaries per stream and applies a 600-second OI grace and a 60-second candle grace. The expected set excludes unreached or out-of-scope periods. Reception time, admission time and canonical acknowledgement are recorded separately.

Reconciliation compares eligible expected keys with real canonical rows. A missed calendar tick can yield missing keys with no run ID or source. Registration alone establishes a monitoring start. A delayed or omitted OI value has an unknown cause until evidence establishes one. Rechecking an existing gap preserves the original detection and attaches a recovery source only after the observation exists. Reconciliation and repair of stored bytes make no additional HTTP requests. The older two-contract range-recovery CLI is documented separately. [Gap registry](gaps-and-lineage.md) · [Historical range recovery](historical-recovery.md)

## Read-only Observatory contract

The factory `crypto_pipeline.parallel.manifest_readback.read_api(root)` reads an existing publication. It opens the ledger with SQLite URI `mode=ro` and `PRAGMA query_only=ON`. Each lookup recomputes the document digest. Verification against the raw files takes place when the publication is built. The public interface has three GET routes under `/v1/publications/{revision}`.

| Suffix | Response |
|---|---|
| `/fleet` | Environment and per-contract counts grouped by disposition |
| `/contracts/{symbol}` | One row per requested period with dataset, UTC end, status, canonical owner and readiness |
| `/contracts/{symbol}/{dataset}/{end_ms}` | The individual period, native values, incoming and owning sources, retrieval time and evidence flags |

A publication is a point-in-time statement. A UI should derive freshness using its chosen as-of time and should count unique market keys across overlapping publications. Display operational success, source verification and market-period completeness independently. OI is outstanding native quantity, and its quoted notional is a separate field. A contract's symbol prefix supplies no evidence for an underlying-token conversion.
