# Rechunk

Rechunk is a .NET library that sits between your chunker and your embedder and decides which chunks are new, which are repeats, and which old vectors to drop.

[![NuGet](https://img.shields.io/nuget/v/Rechunk.svg)](https://www.nuget.org/packages/Rechunk) [![CI](https://github.com/challaravinath/Rechunk/actions/workflows/ci.yml/badge.svg)](https://github.com/challaravinath/Rechunk/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## Why Rechunk

Chunkers split text. Vector stores store vectors. Almost nobody owns the moment in between, when text becomes a vector.

That is where three things quietly break in production: you pay to embed unchanged text over and over, updated documents leave old chunks behind so your AI quotes stale facts, and regulated customer data enters the index with no audit trail and no way to prove it came out.

Rechunk stitches into your existing RAG pipeline so teams can:

- **Cut embedding spend and index bloat:** SHA-256 drops exact repeats, and opt-in SimHash and MinHash drop boilerplate and minor edits before they ever reach your embedder.
- **Keep answers current as documents change:** Revision tracking embeds only what changed, keeps vectors for moved paragraphs, and returns exact orphan chunk IDs to delete from your vector store.
- **Scale stateless workers without duplicate writes:** SQLite, Redis, SQL Server, or Azure SQL holds shared state across workers. Chunks are claimed under a lease (with automatic renewal while embedding runs), committed only after the vector write succeeds, and routed to a replayable dead-letter queue on repeated failure.
- **Unblock security and compliance reviews:** Pre-embed rules flag, mask, or block sensitive fields (with a hook for external detectors). Every decision is logged without raw text, scope keys wrap tenant data locally or in Azure Key Vault, and subject access reports and erasure return an HMAC-SHA256 signed receipt.

Keep your own chunker, embedder, vector store, and database. Stitch Rechunk into the middle:

```text
  YOUR WORKERS                         RECHUNK                                  YOUR STORES
  ============   +--------------------------------------------------------+   =============
                 |                                                        |
  Chunks +       | 1. PII gate, before any fingerprint                    |
  Subject refs ->|    Mask -> Fingerprint (keyed HMAC)                    |
                 |    Block -> ChunkOutcome.Blocked + Audit (no raw text) |
                 |                                                        |
                 | 2. Write path                                          |
                 |    Claim (pending id + lease)                          |
                 |      -> Embed and vector write                         |
                 |      -> Commit + subject index                         |
                 |    Expired-claim sweep ----------------> vector store  |
                 |      (crash after upsert, before commit)               |
                 |                                                        |
                 | 3. Erase subject                                       |
                 |    Freeze and plan -> Delete vectors -> Confirm gone   |
                 |      -> HMAC receipt (KeyVersion)                      |
                 |    Verify looks up that key version after rotation     |
                 +--------------------------------------------------------+
                   State: memory, SQLite, Redis, SQL Server
                   Keys: local wrap, or Azure Key Vault
```

How a chunk moves through that is in [docs/how-it-works.md](docs/how-it-works.md).

## Guarantees

Each row names the test that checks it. The tests run in one process, against the in-memory store and SQLite, and against Redis and SQL Server when those are configured. A multi-process chaos run of the same guarantees is planned for 0.6.0.

Rows marked contract-tested for 0.5.1 compare a batch with the same calls made one at a time. SQLite, Redis and SQL Server each run a claim batch, a band lookup, and an exact row commit batch as their own batch. The timed proof is `dotnet run --project benchmarks/Rechunk.RealData -- --batch-proof`. It writes counts and timings to a folder you choose. The write-up is [Batch write path](docs/benchmarks/batch-proof.md). It records the dataset, the CC-BY-4.0 attribution, and the timings. Those timings are not copied into this table.

On SQLite, a claim batch and an exact row commit batch each run in one transaction. If a row throws, that row is undone, the rows that already finished are committed, and later rows are not started. The caller gets `BatchFailedException<T>` with those finished results. If the transaction cannot be committed, none of its rows are kept. A band lookup is a read, split so each statement stays within SQLite's variable limit.

On Redis, a claim batch and an exact row commit batch each run as one script per chunk of one scope. The keys of one scope share a hash tag, so the script stays on one cluster slot, and each row is decided on its own, in order, from the same clock reading. A band lookup reads the key lists in one script per chunk, then loads the payloads together. Redis does not roll a script back. If a row fails, the rows already written stay, that row is not written, and later rows are not started. The caller gets `BatchFailedException<T>` with those finished results. A claim left behind can be cleared by the expired claim sweep, and running the list again ends on the same rows. A reply that never comes back does not undo the script either, the same as a lost reply on one call. A retry is safe because each row is decided from what is already stored.

On SQL Server, a claim batch and an exact row commit batch each run as one transaction per chunk. The chunk locks its scope rows and its exact rows first, then decides every row in order, then writes the rows it accepted in one command. The rows go across as JSON, so the command stays at a few parameters instead of one parameter per column, which is what would hit SQL Server's limit of 2100. Locks are taken in one order: scope version rows by scope name, then exact rows by scope and hash, with UPDLOCK and HOLDLOCK. A single claim uses that same order for its one row. Two batch writers that follow it do not deadlock. Every lease in the batch uses the clock reading the caller passed. If a row fails, that row is not written, later rows are not started, and the rows already decided are committed. The caller gets `BatchFailedException<T>` with those finished results. If the transaction cannot be committed, that chunk is rolled back and its rows are not in the finished list. A claim left behind can be cleared by the expired claim sweep, and running the list again ends on the same rows. SQL Server does not keep a migrating flag, so a batch does not refuse a scope for that reason. A hash version that does not match the scope is refused, which is the same refusal as one claim, and the rows before it stay. A band lookup reads the key lists in one statement per chunk. The commit the ingestor makes still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have just changed.

| Guarantee | Tests | Level |
| --- | --- | --- |
| No double commits | `Many_parallel_claimers_of_one_hash_give_exactly_one_winner`, `Committing_twice_is_harmless`, `Concurrent_SimHash_near_duplicates_leave_one_committed_chunk` | Integration-tested (0.5.0) |
| No orphan vector after a crash between upsert and commit | `A_crash_after_the_vector_write_and_before_commit_is_cleared_by_the_expired_claim_sweep`, `A_failed_vector_delete_leaves_the_expired_claim_so_the_sweep_can_run_again` | Integration-tested (0.5.0) |
| An erased subject leaves nothing in Rechunk, and the crash sweep leaves no orphan vector | `Erase_removes_the_subject_and_signs_a_receipt`, `A_crash_after_the_vector_write_and_before_commit_is_cleared_by_the_expired_claim_sweep` | Integration-tested (0.5.0) |
| A complete erasure receipt is written only after the vector delete finishes. A failed delete writes an incomplete receipt and throws | `Erasing_leaves_a_receipt_with_counts_and_no_content`, `A_failed_delete_ends_the_erase_with_an_error_and_an_incomplete_receipt_and_a_retry_finishes_it` | Integration-tested (0.5.0) |
| The audit log holds no raw PII | `A_finding_is_audited_by_type_and_span_and_the_value_is_not_in_the_trail`, `A_blocked_chunk_is_audited_and_never_stored_embedded_or_in_the_manifest` | Integration-tested (0.5.0) |
| A blocked chunk is reported to the caller and is not stored | `The_ingestor_reports_a_blocked_chunk_and_does_not_embed_it`, `A_blocked_chunk_is_audited_and_never_stored_embedded_or_in_the_manifest` | Integration-tested (0.5.0) |
| A receipt verifies after the scope key is rotated | `A_receipt_signed_with_v1_verifies_after_the_scope_key_rotates_to_v2` | Integration-tested (0.5.0) |
| A batch of claims, commits or band lookups stores the same rows and returns the same outcomes as the same calls made one at a time, including a duplicate inside the batch, a hash another worker already holds, a lease that has expired, and a chunk the PII policy blocked | `A_batch_of_new_claims_matches_the_same_claims_made_one_at_a_time`, `A_duplicate_inside_a_claim_batch_matches_two_single_claims`, `A_batch_claim_of_a_hash_another_worker_holds_matches_a_single_claim`, `A_batch_claim_after_the_lease_ends_matches_a_single_takeover`, `A_batch_of_commits_matches_the_same_commits_made_one_at_a_time`, `A_band_lookup_for_several_fingerprints_matches_looking_them_up_one_at_a_time`, `An_ingest_of_several_chunks_matches_ingesting_them_one_at_a_time` | Contract-tested (0.5.1) |
| A batch that fails partway through does not commit a chunk that was never claimed, and every claim it leaves can be cleared by the expired-claim sweep. Retrying ends at the same rows as a run that did not fail | `A_claim_batch_that_fails_partway_leaves_claims_the_sweep_can_clear_and_a_retry_finishes`, `A_commit_batch_that_fails_partway_leaves_no_commit_without_a_claim_and_a_retry_finishes` | Contract-tested (0.5.1) |
| Workers that claim and commit in a batch and workers that call them one at a time can race on the same chunks, and each hash still ends with one committed chunk | `Batch_and_single_call_workers_racing_leave_one_committed_chunk_per_hash`, `Batch_and_single_call_workers_racing_on_redis_leave_one_committed_chunk_per_hash`, `Batch_and_single_call_workers_racing_on_sql_server_leave_one_committed_chunk_per_hash` | Contract-tested (0.5.1) |
| SQLite keeps a claim batch and an exact row commit batch to one transaction, and a band lookup to a fixed number of statements while the batch fits in one parameter chunk. An empty batch does no work. A band lookup longer than that chunk still matches the same lookups one at a time | `A_sqlite_batch_uses_one_transaction_and_a_band_lookup_stays_within_one_chunk`, `An_empty_sqlite_batch_and_a_band_lookup_past_the_parameter_chunk_match_single_calls` | Contract-tested (0.5.1). This checks counts, not timings. The [batch proof](docs/benchmarks/batch-proof.md) reports those. |
| A SQLite batch that fails inside its transaction commits the rows that finished, leaves out the row that failed and the rows after it, and does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the expired claim sweep, and a retry ends on the same rows | `A_sqlite_batch_that_fails_inside_the_transaction_keeps_the_finished_rows_and_a_retry_finishes` | Contract-tested (0.5.1) |
| Redis keeps a claim batch and an exact row commit batch to one script per chunk of one scope, and a band lookup to a fixed number of round trips while the keys fit in one chunk. An empty batch does no work. A batch longer than that chunk still matches the same calls one at a time | `A_redis_batch_uses_one_round_trip_per_chunk_and_a_band_lookup_stays_within_one_chunk`, `An_empty_redis_batch_and_a_batch_past_the_chunk_match_single_calls` | Contract-tested (0.5.1). This checks counts, not timings. The [batch proof](docs/benchmarks/batch-proof.md) reports those. |
| A Redis batch that fails partway keeps the rows already written, because a script is not rolled back. It does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the expired claim sweep, and a retry ends on the same rows | `A_redis_batch_that_fails_partway_keeps_the_finished_rows_and_a_retry_finishes` | Contract-tested (0.5.1) |
| SQL Server keeps a claim batch and an exact row commit batch to one transaction per chunk, and a band lookup to a fixed number of statements while the keys fit in one chunk. An empty batch does no work. A batch longer than that chunk still matches the same calls one at a time | `A_sqlserver_batch_uses_one_round_trip_per_chunk_and_a_band_lookup_stays_within_one_chunk`, `An_empty_sqlserver_batch_and_a_batch_past_the_chunk_match_single_calls` | Contract-tested (0.5.1). This checks counts, not timings. The [batch proof](docs/benchmarks/batch-proof.md) reports those. |
| A SQL Server batch that fails partway commits the rows it already decided, leaves out the row that failed and the rows after it, and does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the expired claim sweep, and a retry ends on the same rows. If the transaction cannot be committed, that chunk is rolled back | `A_sqlserver_batch_that_fails_partway_keeps_the_finished_rows_and_a_retry_finishes` | Contract-tested (0.5.1) |

## Benchmarks

None of these runs scores answer quality. The new runs use a counter in place of an embedding model, so the times are the pipeline and the store. Each percent says what it measures, so a dedup figure, an erasure figure, and a PII recall figure stay distinct.

| Industry | Dataset and report | Before Rechunk | After Rechunk | Limits and notes |
| --- | --- | --- | --- | --- |
| Docs / Knowledge bases | [dotnet/docs (400 files, 3 stores)](docs/benchmarks/docs-stores.md) | 8,026 chunks embedded | **18.5% fewer embeds** (6,543 embedded, 1,483 skipped), identical across SQLite, Redis, and SQL Server | Counter embedder. SQL Server commits one row at a time, so that row is slower than Redis or SQLite. |
| Docs / Knowledge bases | [dotnet/docs (second commit)](docs/benchmarks/docs-stores.md) | 8,026 re-embedded, 0 orphan ids | **99.9% fewer embeds** (9 embedded, 8,017 unchanged skipped) and **100% of orphan ids returned** (9 of 9) in 314 ms | SQLite. Same 400 files, 3 weeks later. The 8,017 are chunks the second commit left unchanged. |
| P&C Insurance | [GNOTHEIA v2 (2,305 claims)](docs/benchmarks/insurance.md) | 25,341 documents embedded, no claimant erasure | **100% claimant erasure** (27,644 / 27,644 chunks removed, 0% leftover, 100 / 100 verified receipts). Dedup on these synthetic claims: **0.0% dedup** (2 exact skips). | Synthetic placeholder names (`SYN-Given-16 SYN-Family-94`). This run checks erasure and the two exact skips. |
| Healthcare | [Synthea 10K (400 patients)](docs/benchmarks/healthcare.md) | 20,752 chunks embedded, no patient erasure | **100% patient erasure** (20,752 / 20,752 chunks removed, 0% leftover, 400 / 400 verified receipts). Access reports 5.15 ms median. Built-in PII on this slice: **0% built-in PII**. | Synthea uses 999- SSNs, and the built-in rules do not detect names or streets. |
| Finance | [Gretel English (26,019 docs)](docs/benchmarks/finance.md) | 118,965 labeled PII spans stored as written | Built-in PII caught **94.2% of emails** (2,411 / 2,559), **94.4% of IBANs** (740 / 784), and **87.6% of SSNs** (591 / 675). **5.5% of all 118,965 spans** combined, because names, companies, and streets need a custom or NER detector. | 5,164 of 7,737 email findings were not on a labeled span. I did not score those by hand. |

Every run above is reproducible with [benchmarks/Rechunk.RealData](benchmarks/Rechunk.RealData) against pinned public downloads (SHA-256 verified, no datasets committed).

Earlier .NET 8 baselines: [dotnet/docs, 2,500 files](docs/benchmarks/dotnet-docs.md) skipped 11,675 of 54,085 chunks (21.6%). [PAWS, 8,000 pairs](docs/benchmarks/paws.md) had precision 82.9% and recall 1.0%.

Made up text is in [docs/benchmarks/synthetic.md](docs/benchmarks/synthetic.md).

## Install

```
dotnet add package Rechunk
dotnet add package Rechunk.Storage.Sqlite
dotnet add package Rechunk.Storage.Redis
dotnet add package Rechunk.Storage.SqlServer
dotnet add package Rechunk.VectorData
dotnet add package Rechunk.SemanticKernel
dotnet add package Rechunk.Keys.AzureKeyVault
```

Version 0.4.0 is the current set of packages. They are published when the v0.4.0 tag is pushed. The API can still change before 1.0. Rechunk.Extensions.AI is not published. Rechunk.Storage.SqlServer is included in 0.4.0. With a key provider, a scope can report and erase what it holds about one person. The erase returns a signed receipt.

## Quick start

```csharp
using Rechunk;
using Rechunk.Storage.Sqlite;

var store = new BackedFingerprintStore(new SqliteFingerprintBackend("Data Source=rechunk.db"));
var pipeline = RechunkPipeline.CreateBuilder()
    .UseSimHash()
    .UseFingerprintStore(store)
    .Build();

var chunks = new[] { new ChunkInput(0, "Paid leave is 30 days.") };
var report = await pipeline.DeduplicateAsync("handbook", chunks);
Console.WriteLine(report.UniqueCount);
```

## Packages

| Package | When to use it |
| --- | --- |
| Rechunk | The pipeline, the in memory store, revisions, PII and audit. |
| Rechunk.Storage.Sqlite | One machine, and the store should survive a restart. |
| Rechunk.Storage.Redis | Many workers share the fingerprints, dead letters, revisions and audit log. |
| Rechunk.VectorData | Batched upserts and scoped deletes for a VectorData collection. |
| Rechunk.SemanticKernel | Register Rechunk on a Semantic Kernel builder. |
| Rechunk.Keys.AzureKeyVault | Wrap scope keys with a key that stays in Azure Key Vault. |
| Rechunk.Storage.SqlServer | Fingerprints, revisions, audit, dead letters, the subject index and wrapped scope keys in SQL Server or Azure SQL. Included in 0.4.0. |

## Repository layout

```text
src/
  Rechunk.Core/                  Pipeline, dedup, revisions, PII, subject index, audit, DLQ
  Rechunk.Storage.Sqlite/        SQLite store for single-node persistence
  Rechunk.Storage.Redis/         Redis store for shared multi-worker state
  Rechunk.Storage.SqlServer/     SQL Server and Azure SQL store
  Rechunk.Keys.AzureKeyVault/    Azure Key Vault scope-key wrapping
  Rechunk.Extensions.VectorData/ VectorData batched upserts and scoped deletes
  Rechunk.SemanticKernel/        Semantic Kernel DI integration
  Rechunk.Extensions.AI/         Microsoft.Extensions.AI integration (not published)
tests/
  Rechunk.Core.Tests/            Unit, contract, Redis, and SQL Server tests (.NET 8 and .NET 10)
benchmarks/
  Rechunk.Benchmarks/            Microbenchmarks (BenchmarkDotNet)
  Rechunk.RealData/              Reproducible public-data and compliance runner
samples/
  Sample.Console/                Minimal console ingest example
  Sample.AzureFunction/          Azure Functions build sample
docs/
  benchmarks/                    Full benchmark reports, SHA-256 pins, and reproduce commands
```

## Docs

[How it works](docs/how-it-works.md), [stages](docs/stages.md), [shared store](docs/shared-store.md), [SQL Server and Azure SQL](docs/sqlserver.md), [revisions](docs/revisions.md), [languages](docs/languages.md), [audit, PII and erasure](docs/audit-pii-erasure.md), [threat model](docs/threat-model.md).

## Roadmap

0.5.0 is shipped: lease renewal with fencing tokens, lock-free concurrent near-duplicate handling, atomic resumable erasure, crash-window claim sweeping, and versioned receipt verification. Real-process chaos proofs follow in 0.6.x, live vector DB storage checks in 0.7.0, and the HTTP sidecar plus Python adapters in 0.8.x.

The full breakdown by version is in [ROADMAP.md](ROADMAP.md).

## Build

You need the .NET 10 SDK (see global.json) and the .NET 8 SDK. The libraries build for .NET 8 and .NET 10, and `dotnet test` runs on both.

```
dotnet restore
dotnet build -c Release
dotnet test -c Release
```

`dotnet run --project samples/Sample.Console` runs the sample. To time the SimHash and MinHash code: `dotnet run -c Release --project benchmarks/Rechunk.Benchmarks -- --filter "*SimHash*"` (or `"*MinHash*"`). Add `--job dry` for a quick check. Redis tests run when `RECHUNK_REDIS` holds a connection string, for example `RECHUNK_REDIS=localhost:6379 dotnet test -c Release`. Without it they are skipped. They use their own key prefix per test and remove their keys afterwards. The Azure Functions sample only needs to build, it does not need Azure: `dotnet build samples/Sample.AzureFunction`.

## License

MIT, see LICENSE.
