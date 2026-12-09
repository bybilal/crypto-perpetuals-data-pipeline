# Engine V2 historical range recovery

This candidate recovers an explicitly enumerated set of missing five-minute periods. It uses one fetcher, one canonical writer and the same SQLite request ledger as the existing fleet collector. Each call to `batch` can process at most eight pages. The November 26 live fleet milestone used its separately reviewed 25-member slot implementation. The new 499-member range path is qualified with generated responses on a restored installation.

## Planning

`historical_cli plan ROOT SPEC` opens the canonical database read-only. A specification supplies a unique `range-…` token, `source` (the SHA-256 of the planning checkpoint document), environment, as-of timestamp, finite UTC admission window, page size and a list of `[symbol, dataset, start, stop]` ranges. All timestamps are integer epoch milliseconds. A range includes its first five-minute bucket end and excludes its last bound. The planner checks actual registration and per-stream monitoring starts, the 20-instrument native roster and publication grace. It excludes present keys, splits contiguous missing ends into pages and schedules oldest OI first. Candle requests use open times and the last inclusive millisecond. OI requests use the original timestamps.

The plan retains the actual request paths and encodes each page’s exact target ends by first end, count and the fixed five-minute step. The document includes its environment, metadata source identity, physical GET count, IP weight, independent OI requests, byte limits and admission window. Its SHA-256 covers canonical JSON. An operator must compare the seal with the independently reviewed grant. A digest verifies equality of bytes. The operator records authorization separately.

| Bound | Value |
|---|---|
| Market records per page | 1–499 inclusive |
| Physical requests | One per planned page, zero automatic retries, zero metadata calls |
| Entity bytes | 196,608 per page, 1,572,864 per full eight-page batch |
| Operation-owned growth | Strictly below 64 MiB per batch and 1 GiB across the finite grant |
| Free disk on the shared volume | At least 5 GiB, including an independent 4 GiB reserve |
| Transport | One literal-loopback peer in rehearsal. A separately authorized production invocation uses the single fixed provider TLS host. |
| Rate | The shared admission ledger charges OI requests and candle IP weight independently. A production grant spaces physical starts by at least eight seconds. |
| Duration | A finite grant admits only during its sealed window. Each physical request has a 12-second whole-request deadline. |

## Captures, ownership and interruption

The pipeline and writer locks serialize the batch with cooperating collectors. The dispatch store retains the sealed document in `historical_grants`. Each `historical_pages` row names its operation, physical attempt, entity accounting, outcome and source-backed counts. Admission debits the shared ledger. Immediately before sending a GET, a transaction binds that physical start to its single authorized page. A crash at this boundary can leave a charged start with an uncertain outcome.

The receiver saves the original bytes and receipt, validates framing and response identity, and records the incoming SHA-256 separately. The existing writer commits `raw_files`, native decimal strings, the original source owner, any gap transitions and `v2_capture_commits` atomically. The writer verifies the resulting owners before recording the dispatch acknowledgement. A stored partial or empty response leaves absent periods unresolved. A complete execution can therefore have partial coverage.

| Restart evidence | Behavior |
|---|---|
| Admitted attempt with no finalized capture | Stop for review. Preserve the reservation and evidence. |
| Finalized bytes, verified receipt and wire identity, no SQL marker | Index the saved page once. No second GET. |
| Canonical marker present, dispatch acknowledgement missing | Compare source hash, exact values and owners, then acknowledge locally. |
| Page acknowledged before cursor advancement | Verify the existing receipt and marker, then advance the cursor once. |
| Grant complete | Return its recorded progress without another request. |
| Known write or acknowledgement failure | Stop outbound work. `settle-copy` on an isolated copy requires the reviewed attempt ID and proves the existing source before closing the grant. |
| New denial, exceeded budget, malformed or contradictory data | Preserve the incident and bounded evidence and stop later admissions. |

`historical_cli status` is read-only. It distinguishes admissions, charged physical starts, observed response headers, fully read entities, indexed pages, returned members, distinct returned keys, matches, inserts, duplicate values, conflicts, local repairs, registry transitions and remaining missing targets. A locally repaired insertion and a recovered registered gap can refer to the same observation. The canonical raw-file owner remains authoritative.

## Reproduce the tests

```sh
python scripts/offline.py test tests/test_historical_range.py
python scripts/offline.py test
```

The qualification harness in `lab/qualify_historical.py` accepts a disposable restored root, a pristine coordinated checkpoint and a new report directory. It runs under the existing lab guard with literal loopback enabled. The `post` scenario checks all original market values and source IDs, the 20-contract publication, expected page members, resource measurements and final SQLite integrity. The `earlier` scenario exercises one separate page of the earliest monitored OI. Both generate synthetic prices and quantities in the disposable root.

A later live operation requires its own finite grant, fresh coordinated backup, owner-only approval file pinned by SHA-256, exact clean source revision, verified ordinary-job handoff, specific incident handling and post-operation restoration. The CLI provides no breaker-clearance or scheduler command. Production approval for this candidate is limited by the implementation to one batch of at most eight pages.
