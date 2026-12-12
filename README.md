# Rechunk

Rechunk is a .NET library I wrote for the gap between a chunker and an embedder. It decides which chunks are new, which are repeats, and which old vectors to drop.

[![NuGet](https://img.shields.io/nuget/v/Rechunk.svg)](https://www.nuget.org/packages/Rechunk) [![CI](https://github.com/challaravinath/Rechunk/actions/workflows/ci.yml/badge.svg)](https://github.com/challaravinath/Rechunk/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## Why

A chunker splits text. A vector store stores vectors. The write in between is where the index gets expensive and hard to account for.

Retries send the same chunk again. Overlapping workers both treat it as new, so the same text is embedded twice. Exact copies, a moved paragraph, a repeated footer, and a small edit become extra vectors, and the old chunk is often left in the index after the document has changed.

Personal data can be fingerprinted and embedded before anyone looks at it. A deletion that removes one chunk leaves the near copies, so the person is still in the index. When a log exists, it often holds the text, and the trail is another copy.

## Install

Rechunk is at version 0.5.1, the same number as the v0.5.1 tag. Every package in this repository is 0.5.1.

```text
dotnet add package Rechunk
dotnet add package Rechunk.Storage.Sqlite
dotnet add package Rechunk.Storage.Redis
dotnet add package Rechunk.Storage.SqlServer
dotnet add package Rechunk.VectorData
dotnet add package Rechunk.SemanticKernel
dotnet add package Rechunk.Keys.AzureKeyVault
```

You only need the packages for the stores and integrations you use. `Rechunk` alone gives you the pipeline and the in-memory store. The API can still change before 1.0.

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

`UniqueCount` is the number of chunks that were new to the `handbook` scope. The rest of the write path (claims, batches, the PII gate, the sweep, erasure) is in [docs/how-it-works.md](docs/how-it-works.md), and a larger runnable example is in [samples/Sample.Console](samples/Sample.Console).

## Packages

| Package | When to use it |
| --- | --- |
| Rechunk | The pipeline, the in-memory store, revisions, PII, audit, and erasure. |
| Rechunk.Storage.Sqlite | One machine, and the store should survive a restart. |
| Rechunk.Storage.Redis | Many workers share the fingerprints, dead letters, revisions, and audit log. |
| Rechunk.VectorData | Batched upserts and scoped deletes for a VectorData collection. |
| Rechunk.SemanticKernel | Register Rechunk on a Semantic Kernel builder. |
| Rechunk.Keys.AzureKeyVault | Wrap scope keys with a key that stays in Azure Key Vault. |
| Rechunk.Storage.SqlServer | Fingerprints, revisions, audit, dead letters, the subject index, and wrapped scope keys in SQL Server or Azure SQL. Included since 0.4.0. |

## How

I kept the chunker, the embedder, the vector store, and the database as yours. Rechunk owns the decision in the middle.

1. **PII gate, before any fingerprint.** Flag, mask, or block. Mask replaces the span, then the hash is taken. Block returns `ChunkStatus.Blocked`, writes an audit line with the type and the span, and does not hash, claim, embed, or store the chunk.
2. **Claim, then write, then commit.** The claim is a pending id, a lease, and a lease token. The vector write happens while that claim is held. Commit runs only after the write succeeds. A retry with the same holder gets the claim back. Another worker sees `InFlight` until the lease ends. `TryRenewLeaseAsync` extends the lease only when the token still matches.
3. **Batch write path.** `ClaimBatchAsync`, `CommitBatchAsync`, and `LookupBandsBatchAsync` take a list and return one result per item, in order. The in-memory store runs that list as one call after another. SQLite, Redis, and SQL Server each run a claim batch, an exact-row commit batch, and a band lookup as their own batch.
4. **Expired-claim sweep.** A crash after the upsert and before commit leaves a pending claim and a vector. `ChunkIngestor.SweepExpiredClaimsAsync` deletes those ids from the vector sink first, and drops the claim only after the delete succeeds. A failed delete leaves the claim, so the sweep can run again.
5. **Subject index and a resumable erasure plan.** A subject id is HMAC-SHA256 under the scope key. The raw value is not stored. Erasure freezes a plan, deletes in batches, and signs the receipt only after every planned delete has succeeded. `ResumeErasureAsync` continues a plan that stopped. `VerifyErasureReceiptAsync` checks the signature with the key version on the receipt, including after rotation.
6. **Audit trail.** Each decision is an event with ids, counts, a finding type, and a span. The chunk text and the finding value are not in the log. A chunk that keeps failing goes to a dead-letter queue that can be replayed.

```mermaid
flowchart TD
  subgraph APP["Your App"]
    IN["Chunks + Subject Refs"]
  end

  subgraph RECHUNK["Rechunk"]
    PII["1. PII Gate (before fingerprint)"]
    BLK["Blocked + Audit (no raw text)"]
    CLM["2. Fingerprint & Claim (lease + token, single or batch)"]
    EMB["3. Embed & Upsert (via your embedder + vector store)"]
    CMT["4. Atomic Commit + HMAC Subject Index + Audit"]
    SWP["Expired-Claim Sweep<br/>Delete orphan vector first, then drop claim"]
    ERS["Resumable Erasure<br/>Freeze plan, delete vectors, sign HMAC receipt"]

    PII -- "Block" --> BLK
    PII -- "Pass / Mask" --> CLM
    CLM --> EMB
    EMB -- "Upsert OK" --> CMT
    CMT ~~~ SWP
    CMT ~~~ ERS
  end

  subgraph INFRA["Your Stores & Keys"]
    direction LR
    VEC["Vector Store"]
    ST["State: InMemory, SQLite, Redis, SQL Server"]
    KMS["Keys: Local wrap or Azure Key Vault"]
  end

  IN --> PII
  RECHUNK --> INFRA
```

How one chunk moves through that is in [docs/how-it-works.md](docs/how-it-works.md).

## Guarantees

Each row names the test files that check it and the page that records the evidence. The exact test method names are listed under the table. The tests run in one process. The in-memory store and SQLite always run. Redis runs when `RECHUNK_REDIS` is set. SQL Server runs when `RECHUNK_SQLSERVER` is set. With those unset, those tests skip. A multi-process chaos run of the same guarantees is planned for 0.6.0 and is not part of 0.5.1.

The rows marked 0.5.0 were added in 0.5.0 and still hold in 0.5.1. The contract rows are the batch write path that shipped in 0.5.1, on the in-memory store, SQLite, Redis, and SQL Server. The 0.5.1 CI run times all four stores. Its figures are under Evidence below. A contract row compares a batch with the same calls made one at a time. Timings are not in this table. They are in the [batch proof](docs/benchmarks/batch-proof.md) and the [evidence index](docs/evidence.md).

A batch that fails does not finish the same way on every store:

- SQLite keeps a claim batch and an exact-row commit batch in one transaction. If a row throws, that row is undone, the rows that already finished are committed, and later rows are not started. The caller gets `BatchFailedException<T>` with those finished results. If the transaction cannot be committed, none of its rows are kept. A band lookup is a read, split so each statement stays within SQLite's variable limit.
- Redis keeps a claim batch and an exact-row commit batch to one script per chunk of one scope. The keys of one scope share a hash tag, so the script stays on one cluster slot, and each row is decided on its own, in order, from the same clock reading. Redis does not roll a script back. Rows already written stay, the failed row is not written, and later rows are not started. A lost reply does not undo the script. A retry is safe because each row is decided from what is already stored.
- SQL Server keeps a claim batch and an exact-row commit batch to one transaction per chunk. The chunk locks scope rows by scope name, then exact rows by scope and hash, with `UPDLOCK` and `HOLDLOCK`, then writes the accepted rows as JSON so the command stays under the 2100 parameter limit. If a row fails, that row is not written, later rows are not started, and the rows already decided are committed. If the transaction cannot be committed, that chunk is rolled back. SQL Server does not keep a migrating flag, so a batch does not refuse a scope for that reason. A hash version that does not match the scope is refused, and the rows before it stay.

On every store, a claim left behind can be cleared by the expired-claim sweep, and running the list again ends on the same rows. An empty batch does no work. The commit the ingestor makes still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have just changed.

| Guarantee | Tests | Evidence | Level |
| --- | --- | --- | --- |
| **No double commits.** Parallel claimers of one hash give one winner, a second commit is harmless, and concurrent near duplicates leave one committed chunk. | [FingerprintStoreContract.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs). Runners: [FingerprintStoreContractTests.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContractTests.cs), [SqlServerStoreTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerStoreTests.cs). | [Batch proof](docs/benchmarks/batch-proof.md) (one committed chunk per hash), [evidence](docs/evidence.md#what-ci-proves) | Integration (since 0.5.0) |
| **No orphan vector after a crash.** A crash between upsert and commit is cleared by the sweep. A failed vector delete leaves the claim so the sweep can run again. | [FingerprintStoreContract.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs) | [Batch proof](docs/benchmarks/batch-proof.md) (leftover claims 0), [evidence](docs/evidence.md#invariants-and-ci) | Integration (since 0.5.0) |
| **Erasure leaves nothing behind.** An erased subject leaves nothing in Rechunk, and the crash sweep leaves no orphan vector. | [EraseSubjectTests.cs](tests/Rechunk.Core.Tests/EraseSubjectTests.cs), [FingerprintStoreContract.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs) | [Insurance](docs/benchmarks/insurance.md) and [healthcare](docs/benchmarks/healthcare.md) (0 leftover chunks, every receipt verified), [evidence](docs/evidence.md#other-measured-runs) | Integration (since 0.5.0) |
| **Receipts follow the delete.** A complete erasure receipt is written only after the vector delete finishes. A failed delete writes an incomplete receipt and throws, and a later retry finishes it. | [RevisionTrackerContract.Audit.cs](tests/Rechunk.Core.Tests/Store/RevisionTrackerContract.Audit.cs), [ErasurePlanContract.cs](tests/Rechunk.Core.Tests/Store/ErasurePlanContract.cs) | Completed public erasures verify in [Insurance](docs/benchmarks/insurance.md) and [healthcare](docs/benchmarks/healthcare.md). The failed-delete path is the test, [evidence](docs/evidence.md#invariants-and-ci). | Integration (since 0.5.0) |
| **No raw PII in the audit log.** A finding is stored as a type and a span. A blocked chunk is audited and is not stored, embedded, or kept in the manifest. | [RevisionTrackerContract.Audit.cs](tests/Rechunk.Core.Tests/Store/RevisionTrackerContract.Audit.cs) | [Evidence](docs/evidence.md#invariants-and-ci). The public PII pages score detector overlap with labeled spans. This test is the audit-log check. | Integration (since 0.5.0) |
| **Blocked chunks are reported, not stored.** A blocked chunk is reported to the caller and is not stored. | [PiiPolicyTests.cs](tests/Rechunk.Core.Tests/Pii/PiiPolicyTests.cs), [RevisionTrackerContract.Audit.cs](tests/Rechunk.Core.Tests/Store/RevisionTrackerContract.Audit.cs) | [Finance](docs/benchmarks/finance.md) (block policy on the labeled set), [evidence](docs/evidence.md#invariants-and-ci) | Integration (since 0.5.0) |
| **Receipts survive key rotation.** A receipt verifies after the scope key is rotated. | [KeyRotationTests.cs](tests/Rechunk.Core.Tests/KeyRotationTests.cs), [SqlServerStoreTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerStoreTests.cs), [AzureKeyVaultKeyProviderTests.cs](tests/Rechunk.Core.Tests/AzureKeyVaultKeyProviderTests.cs) | [Evidence](docs/evidence.md#invariants-and-ci). These tests cover rotation on the local wrap, on SQL Server, and on the Key Vault provider. | Integration (since 0.5.0) |
| **A batch matches single calls.** A batch of claims, commits, or band lookups stores the same rows and returns the same outcomes as the same calls made one at a time, including duplicates inside the batch, a hash another worker holds, an expired lease, and a chunk the PII policy blocked. | [BatchWriteContract.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs). Runner: [BatchWriteContractTests.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContractTests.cs). | [Batch proof](docs/benchmarks/batch-proof.md) (identical committed rows, 0 mismatches), [evidence](docs/evidence.md#what-ci-proves) | Contract (0.5.1) |
| **A failed batch stays safe.** A batch that fails partway does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the sweep, and a retry ends at the same rows as a run that did not fail. | [BatchWriteContract.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs) | [Batch proof](docs/benchmarks/batch-proof.md) (no commit without a claim, leftover claims 0), [evidence](docs/evidence.md#invariants-and-ci) | Contract (0.5.1) |
| **Batch and single-call workers can race.** Workers that claim and commit in a batch, and workers that call them one at a time, can race on the same chunks. Each hash still ends with one committed chunk. | [BatchWriteContract.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs), [RedisNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs), [SqlServerNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs). CI harness: [BatchProof.Checks.cs](benchmarks/Rechunk.RealData/BatchProof.Checks.cs). | [Batch proof](docs/benchmarks/batch-proof.md) (`WritePathInvariant` seeds 1, 2, and 3), [evidence](docs/evidence.md#what-ci-proves) | Contract (0.5.1) |
| **SQLite batches are bounded.** A claim batch and an exact-row commit batch use one transaction, and a band lookup uses a fixed number of statements while it fits in one parameter chunk. An empty batch does no work. A longer band lookup still matches the same lookups one at a time. | [SqliteNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqliteNativeBatchTests.cs) | [Batch proof](docs/benchmarks/batch-proof.md), [evidence](docs/evidence.md#four-store-summary). This row checks counts. Timings are on the batch proof page. | Contract (0.5.1) |
| **A failed SQLite batch keeps finished rows.** A batch that fails inside its transaction commits the rows that finished, leaves out the failed row and the rows after it, and does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the sweep, and a retry ends on the same rows. | [SqliteNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqliteNativeBatchTests.cs) | [Evidence](docs/evidence.md#invariants-and-ci). The [Batch proof](docs/benchmarks/batch-proof.md) checks the successful path (same rows, leftover claims 0). The in-transaction failure is this test. | Contract (0.5.1) |
| **Redis batches are bounded.** A claim batch and an exact-row commit batch use one script per chunk of one scope, and a band lookup uses a fixed number of round trips while the keys fit in one chunk. An empty batch does no work. A longer batch still matches the same calls one at a time. | [RedisNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs) | [Batch proof](docs/benchmarks/batch-proof.md), [evidence](docs/evidence.md#four-store-summary). This row checks counts. Timings are on the batch proof page. | Contract (0.5.1) |
| **A failed Redis batch keeps written rows.** A batch that fails partway keeps the rows already written, because a script is not rolled back, and does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the sweep, and a retry ends on the same rows. | [RedisNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs) | [Evidence](docs/evidence.md#invariants-and-ci). The [Batch proof](docs/benchmarks/batch-proof.md) checks the successful path. The script-is-not-rolled-back path is this test. | Contract (0.5.1) |
| **SQL Server batches are bounded.** A claim batch and an exact-row commit batch use one transaction per chunk, and a band lookup uses a fixed number of statements while the keys fit in one chunk. An empty batch does no work. A longer batch still matches the same calls one at a time. | [SqlServerNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs) | [Batch proof](docs/benchmarks/batch-proof.md), [evidence](docs/evidence.md#four-store-summary). This row checks counts. Timings are on the batch proof page. | Contract (0.5.1) |
| **A failed SQL Server batch keeps decided rows.** A batch that fails partway commits the rows it already decided, leaves out the failed row and the rows after it, and does not commit a chunk that was never claimed. Every claim it leaves can be cleared by the sweep, and a retry ends on the same rows. If the transaction cannot be committed, that chunk is rolled back. | [SqlServerNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs) | [Evidence](docs/evidence.md#invariants-and-ci). The [Batch proof](docs/benchmarks/batch-proof.md) checks the successful path. The partial-transaction failure is this test. | Contract (0.5.1) |

<details>
<summary>Exact test methods by guarantee</summary>

- **No double commits:** [FingerprintStoreContract.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs): `Many_parallel_claimers_of_one_hash_give_exactly_one_winner`, `Committing_twice_is_harmless`, `Concurrent_SimHash_near_duplicates_leave_one_committed_chunk`. Runners: [FingerprintStoreContractTests.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContractTests.cs), [SqlServerStoreTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerStoreTests.cs).
- **No orphan vector after a crash:** [FingerprintStoreContract.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs): `A_crash_after_the_vector_write_and_before_commit_is_cleared_by_the_expired_claim_sweep`, `A_failed_vector_delete_leaves_the_expired_claim_so_the_sweep_can_run_again`.
- **Erasure leaves nothing behind:** [EraseSubjectTests.cs](tests/Rechunk.Core.Tests/EraseSubjectTests.cs): `Erase_removes_the_subject_and_signs_a_receipt`. [FingerprintStoreContract.cs](tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs): `A_crash_after_the_vector_write_and_before_commit_is_cleared_by_the_expired_claim_sweep`.
- **Receipts follow the delete:** [RevisionTrackerContract.Audit.cs](tests/Rechunk.Core.Tests/Store/RevisionTrackerContract.Audit.cs): `Erasing_leaves_a_receipt_with_counts_and_no_content`, `A_failed_delete_ends_the_erase_with_an_error_and_an_incomplete_receipt_and_a_retry_finishes_it`. [ErasurePlanContract.cs](tests/Rechunk.Core.Tests/Store/ErasurePlanContract.cs): `A_sink_failure_mid_batch_leaves_a_plan_that_a_later_resume_finishes`.
- **No raw PII in the audit log:** [RevisionTrackerContract.Audit.cs](tests/Rechunk.Core.Tests/Store/RevisionTrackerContract.Audit.cs): `A_finding_is_audited_by_type_and_span_and_the_value_is_not_in_the_trail`, `A_blocked_chunk_is_audited_and_never_stored_embedded_or_in_the_manifest`.
- **Blocked chunks are reported, not stored:** [PiiPolicyTests.cs](tests/Rechunk.Core.Tests/Pii/PiiPolicyTests.cs): `The_ingestor_reports_a_blocked_chunk_and_does_not_embed_it`. [RevisionTrackerContract.Audit.cs](tests/Rechunk.Core.Tests/Store/RevisionTrackerContract.Audit.cs): `A_blocked_chunk_is_audited_and_never_stored_embedded_or_in_the_manifest`.
- **Receipts survive key rotation:** [KeyRotationTests.cs](tests/Rechunk.Core.Tests/KeyRotationTests.cs), [SqlServerStoreTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerStoreTests.cs), and [AzureKeyVaultKeyProviderTests.cs](tests/Rechunk.Core.Tests/AzureKeyVaultKeyProviderTests.cs): `A_receipt_signed_with_v1_verifies_after_the_scope_key_rotates_to_v2`.
- **A batch matches single calls:** [BatchWriteContract.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs): `A_batch_of_new_claims_matches_the_same_claims_made_one_at_a_time`, `A_duplicate_inside_a_claim_batch_matches_two_single_claims`, `A_batch_claim_of_a_hash_another_worker_holds_matches_a_single_claim`, `A_batch_claim_after_the_lease_ends_matches_a_single_takeover`, `A_batch_of_commits_matches_the_same_commits_made_one_at_a_time`, `A_band_lookup_for_several_fingerprints_matches_looking_them_up_one_at_a_time`, `An_ingest_of_several_chunks_matches_ingesting_them_one_at_a_time`. Runner: [BatchWriteContractTests.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContractTests.cs).
- **A failed batch stays safe:** [BatchWriteContract.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs): `A_claim_batch_that_fails_partway_leaves_claims_the_sweep_can_clear_and_a_retry_finishes`, `A_commit_batch_that_fails_partway_leaves_no_commit_without_a_claim_and_a_retry_finishes`.
- **Batch and single-call workers can race:** [BatchWriteContract.cs](tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs): `Batch_and_single_call_workers_racing_leave_one_committed_chunk_per_hash`. [RedisNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs): `Batch_and_single_call_workers_racing_on_redis_leave_one_committed_chunk_per_hash`. [SqlServerNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs): `Batch_and_single_call_workers_racing_on_sql_server_leave_one_committed_chunk_per_hash`. The CI harness repeats that check in [BatchProof.Checks.cs](benchmarks/Rechunk.RealData/BatchProof.Checks.cs).
- **SQLite batches are bounded:** [SqliteNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqliteNativeBatchTests.cs): `A_sqlite_batch_uses_one_transaction_and_a_band_lookup_stays_within_one_chunk`, `An_empty_sqlite_batch_and_a_band_lookup_past_the_parameter_chunk_match_single_calls`.
- **A failed SQLite batch keeps finished rows:** [SqliteNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqliteNativeBatchTests.cs): `A_sqlite_batch_that_fails_inside_the_transaction_keeps_the_finished_rows_and_a_retry_finishes`.
- **Redis batches are bounded:** [RedisNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs): `A_redis_batch_uses_one_round_trip_per_chunk_and_a_band_lookup_stays_within_one_chunk`, `An_empty_redis_batch_and_a_batch_past_the_chunk_match_single_calls`.
- **A failed Redis batch keeps written rows:** [RedisNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs): `A_redis_batch_that_fails_partway_keeps_the_finished_rows_and_a_retry_finishes`.
- **SQL Server batches are bounded:** [SqlServerNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs): `A_sqlserver_batch_uses_one_round_trip_per_chunk_and_a_band_lookup_stays_within_one_chunk`, `An_empty_sqlserver_batch_and_a_batch_past_the_chunk_match_single_calls`.
- **A failed SQL Server batch keeps decided rows:** [SqlServerNativeBatchTests.cs](tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs): `A_sqlserver_batch_that_fails_partway_keeps_the_finished_rows_and_a_retry_finishes`.

</details>

## Evidence

The dataset list, the license or terms for each set, and the four-store figures live in [docs/evidence.md](docs/evidence.md) and [docs/benchmarks/batch-proof.md](docs/benchmarks/batch-proof.md). The full tables stay on those pages.

GitHub Actions run [48790710936](https://github.com/challaravinath/Rechunk/actions/runs/48790710936), commit `f2b4259`, on 2026-12-11, passed on InMemory, SQLite 3.53.3, Redis 7.4.12, and SQL Server 16.0.4335.5. The sample is 40 files and the first 800 chunks of dotnet/docs, pin `82937f4b2a89a5a160719ada30fe4cdab947907a`, seed 2026, under CC-BY-4.0. Single call and batch both committed 731 rows on every store, with 0 mismatches, no committed chunk without a claim, and 0 leftover claims. `WritePathInvariant` seeds 1, 2, and 3 passed on every store. The clock starts after the fingerprints exist, so an embedder is not in the time. Median, p95, and round trips are on those two pages.

The other sets on the [evidence index](docs/evidence.md#datasets-and-licenses) are Gretel synthetic finance, English (Apache-2.0), the Synthea 10k COVID CSV (unrestricted use, as stated on the downloads page), GNOTHEIA synthetic insurance v2 (Apache-2.0), and PAWS wiki labeled final (free to use for any purpose, with credit to Google LLC appreciated). Planted edits are generated by the harness. None of these runs scores answer quality. A dedup percent, an erasure percent, and a PII overlap percent are different measurements.

| Industry | Dataset and report | Before Rechunk | After Rechunk | Limits and notes |
| --- | --- | --- | --- | --- |
| Docs / Knowledge bases | [dotnet/docs (400 files, 3 stores)](docs/benchmarks/docs-stores.md) | 8,026 chunks embedded | **18.5% fewer embeds** (6,543 embedded, 1,483 skipped), identical across SQLite, Redis, and SQL Server | Counter embedder. On that page SQL Server committed one row at a time, so that store is the slow row. |
| Docs / Knowledge bases | [dotnet/docs (second commit)](docs/benchmarks/docs-stores.md) | 8,026 re-embedded, 0 orphan ids | **99.9% fewer embeds** (9 embedded, 8,017 unchanged skipped) and **100% of orphan ids returned** (9 of 9) in 314 ms | SQLite. Same 400 files, 3 weeks later. The 8,017 are chunks the second commit left unchanged. |
| P&C Insurance | [GNOTHEIA v2 (2,305 claims)](docs/benchmarks/insurance.md) | 25,341 documents embedded, no claimant erasure | **100% claimant erasure** (27,644 / 27,644 chunks removed, 0% leftover, 100 / 100 verified receipts). Dedup on these synthetic claims: **0.0% dedup** (2 exact skips). | Synthetic placeholder names (`SYN-Given-16 SYN-Family-94`). This run checks erasure and the two exact skips. |
| Healthcare | [Synthea 10K (400 patients)](docs/benchmarks/healthcare.md) | 20,752 chunks embedded, no patient erasure | **100% patient erasure** (20,752 / 20,752 chunks removed, 0% leftover, 400 / 400 verified receipts). Access reports 5.15 ms median. Built-in PII on this slice: **0% built-in PII**. | Synthea uses 999- SSNs, and the built-in rules do not detect names or streets. |
| Finance | [Gretel English (26,019 docs)](docs/benchmarks/finance.md) | 118,965 labeled PII spans stored as written | Built-in PII caught **94.2% of emails** (2,411 / 2,559), **94.4% of IBANs** (740 / 784), and **87.6% of SSNs** (591 / 675). **5.5% of all 118,965 spans** combined, because names, companies, and streets need a custom or NER detector. | 5,164 of 7,737 email findings were not on a labeled span. I did not score those by hand. |

Every run above is reproducible with [benchmarks/Rechunk.RealData](benchmarks/Rechunk.RealData/README.md) against pinned public downloads (SHA-256 verified, no datasets committed).

Earlier .NET 8 baselines: [dotnet/docs, 2,500 files](docs/benchmarks/dotnet-docs.md) skipped 11,675 of 54,085 chunks (21.6%). [PAWS, 8,000 pairs](docs/benchmarks/paws.md) had precision 82.9% and recall 1.0%.

Results on generated text are in [docs/benchmarks/synthetic.md](docs/benchmarks/synthetic.md).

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
  evidence.md                    Index of public datasets, licenses, and the four-store CI proof
```

`src` also holds that embedding-generator wrapper. It is not packed for NuGet.

## Docs

[How it works](docs/how-it-works.md), [stages](docs/stages.md), [shared store](docs/shared-store.md), [SQL Server and Azure SQL](docs/sqlserver.md), [revisions](docs/revisions.md), [languages](docs/languages.md), [PII](docs/pii.md), [erasure](docs/erasure.md), [audit](docs/audit.md), [audit, PII and erasure](docs/audit-pii-erasure.md), [evidence](docs/evidence.md), [threat model](docs/threat-model.md).

## Roadmap

0.5.1 is the current tagged release. It adds the batch write path (`ClaimBatchAsync`, `CommitBatchAsync`, and `LookupBandsBatchAsync`), native batches on SQLite, Redis, and SQL Server, and a CI proof that times all four stores. It builds on 0.5.0: lease renewal with a fencing token, one winner when two workers commit near duplicates, resumable erasure (freeze, delete, then sign), the expired-claim sweep, and receipt checks against the key version on the receipt.

Next is a multi-process chaos runner in 0.6.0, live vector store checks in 0.7.0, and an HTTP sidecar plus Python adapters in 0.8.x. The longer list is in [ROADMAP.md](ROADMAP.md).

## Build

You need the .NET 10 SDK (see [global.json](global.json)) and the .NET 8 SDK. The libraries build for .NET 8 and .NET 10, and `dotnet test` runs on both.

```text
dotnet restore
dotnet build -c Release
dotnet test -c Release
```

`dotnet run --project samples/Sample.Console` runs the sample. To time the SimHash and MinHash code: `dotnet run -c Release --project benchmarks/Rechunk.Benchmarks -- --filter "*SimHash*"` (or `"*MinHash*"`). Add `--job dry` for a quick check. Redis tests run when `RECHUNK_REDIS` holds a connection string, for example `RECHUNK_REDIS=localhost:6379 dotnet test -c Release`. SQL Server tests run when `RECHUNK_SQLSERVER` holds one. Without them those tests are skipped. They use their own key prefix per test and remove their keys afterwards. The Azure Functions sample only needs to build, it does not need Azure: `dotnet build samples/Sample.AzureFunction`.

## License

MIT, see [LICENSE](LICENSE).
