# First live 20-contract collection

On November 26, 2026 at 09:36 UTC, macOS launchd fired one approved Engine V2 window. The operator's private before-and-after audit checked the original response bytes, SQLite rows and read-only API. The measurements below come from that run. Public fixtures generate independent examples.

| Observable | Verified result |
|---|---|
| Roster | 20 native USDⓈ-M contracts, with one OI stream and one candle stream each |
| Enrollment before collection | 18 new contracts and 36 new monitoring starts. Enrollment inserted zero observations. |
| OI | 25 timestamps per contract, 07:25 through 09:25 UTC inclusive. All 500 rows were new. |
| Candles | 25 five-minute bucket ends per contract, 07:35 through 09:35 UTC inclusive. All 500 rows were new. |
| Transport | 20 OI GETs, 20 candle GETs and one shared metadata GET. All 41 returned HTTP 200, totaling 1,342,421 response-entity bytes. |
| Provenance | All 1,000 native observations matched the persisted values and original source owners. Zero unresolved targets in this slot. |
| Preservation | 15,639 earlier market observations and 5,306 earlier source records matched their backups. All three databases passed integrity checks with zero foreign-key violations. |
| Resources and closure | 10,770,464 bytes of peak operation-owned storage against a 67,108,864-byte cap. The writer drained, the window closed, the original paused collector was restored and catch-up stayed disabled. |
| Consumer verification | 20 fleet members, 1,000 contract matrix cells and 40 latest individual Period Inspector records matched the verified evidence. |

Each page requested 25 periods. A single firing can therefore verify a little over two hours per stream. Overlapping subsequent firings can return matching rows. A second sighting keeps the first canonical owner and does not count as a new market observation.

## Release lineage

The live collection used Engine V2 binding commit `cf81b398b13c05fc8ee6cc660df5843a9509b6cd`, tree `0adf9ede90ebb0958f43a0a4e672e18a66c64c58`. That checkout had an independent release history. This publication ports the relevant source and tests onto the existing public `main` history rooted for this contribution at `6fbcd046737f16a362ab265caea1a10298b3ec66`. Bilal Akhtar (`bybilal`) authored the underlying work. The original local commits retain their own identities.

The binding depends on the v4 market schema, lifecycle extension v2, access breaker, durable fetch/writer engine, manifest adapter and whole-window storage guard. Its predecessor check accepted a previously completed two-contract canary on a separately frozen revision. The public rehearsal exercises that predecessor protocol with synthetic evidence. The separate public revision retains the verifier but omits private host paths, receipt digests, operator tokens and database-local metadata IDs. The 20 native specifications and their order are preserved. Removing private source bookkeeping gives the public manifest a distinct SHA-256. A rehearsal constructs its own metadata source from that projection.

## What each qualification establishes

| Mode | Evidence it supplies | Boundary |
|---|---|---|
| Offline qualification | Reproducible synthetic pages, four manifest sizes, local TLS, bounded admissions, failure injection, ownership and API reads | No claim about provider reachability or current market values |
| Supervised live slot | Actual scheduled execution, HTTP responses and 1,000 verified memberships for the UTC periods above | One bounded observation window |
| Recurring fleet collection | Would measure overlap, scheduling reliability, resource growth, recovery debt and sustained freshness across slots | Requires a separate operating decision and verification |

The established design work for Fleet, integrity and the three Daily History navigation alternatives can consume the same read-only contract. This release makes no layout choice.
