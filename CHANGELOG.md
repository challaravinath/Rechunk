# Changelog

All notable changes to Rechunk are listed here.

## 0.5.1 - 2026-12-12

### Batches on the write path
`ClaimBatchAsync`, `CommitBatchAsync` and `LookupBandsBatchAsync` take a list and return one result per item, in the same order. The in memory store has no batch of its own, and neither does a store that does not replace these methods. Those run the list as one call after another, so a batch matches the single calls. If one call throws, the earlier ones have finished and the later ones are not started. The ingestor commits the chunks it has just written as one batch. A dedup pass looks up bands for the whole batch once, and claims the chunks that are all new in one batch. A chunk that is a copy of another in the same batch is still decided one at a time, because that decision depends on the claim before it.

### SQLite batches
SQLite claims a list, and commits a list of exact rows, in one transaction. The statements are prepared once and reused. A band lookup reads the key lists in statements that stay within SQLite's variable limit, and a longer list is split into chunks. Results stay in order, with the same lease, the same lease token, and the same refusal when a scope is mid migration. If a row throws, that row is undone, the rows already finished are committed, and later rows are not started. `BatchFailedException<T>` carries those finished results. If the transaction cannot be committed, nothing from it is kept. The commit the ingestor makes still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have just changed.

### Redis batches
Redis claims a list, and commits a list of exact rows, as one script per chunk of one scope. The keys of one scope already share a hash tag, so the script touches one cluster slot, and each row keeps its own lease and its own lease token. A band lookup reads the key lists in one script per chunk, then loads the payloads in one call. Results stay in order, from the same clock reading, and a scope that is mid migration is refused. Redis does not roll a script back. If a row fails, the rows already written stay, that row is not written, and later rows are not started. `BatchFailedException<T>` carries those finished results. A retry sees the rows that landed and ends in the same place as a run that did not fail.

### SQL Server batches
SQL Server claims a list, and commits a list of exact rows, as one transaction per chunk. The chunk locks scope rows in scope name order, then exact rows in hash order, with UPDLOCK and HOLDLOCK, and only then decides the rows. The accepted rows are written by one command. They travel as JSON, so the command does not add a parameter per column and stays under the 2100 parameter limit. Two batch writers that lock in that order do not deadlock. A single claim locks its scope and then its hash, and a single commit locks only its hash. Results stay in order, from the same clock reading, with the same lease and the same lease token as one call at a time. If a row fails, that row is not written, later rows are not started, and the rows already decided are committed. `BatchFailedException<T>` carries those finished results. If the transaction cannot be committed, that chunk is rolled back and its rows are not in the finished list. A retry sees the rows that landed and ends in the same place as a run that did not fail. SQL Server does not keep a migrating flag, so a batch does not refuse a scope for that reason. A hash version that does not match the scope is refused, and the rows before it stay. A band lookup reads its key lists in one statement per chunk. The commit the ingestor makes still checks near duplicates one chunk at a time.

### Batch proof
`benchmarks/Rechunk.RealData --batch-proof` times the batch write path against single calls on a pinned dotnet/docs sample, checks the rows, and writes the counts to a folder you choose rather than into docs/benchmarks. `.github/workflows/batch-proof.yml` runs the same proof on InMemory, SQLite, Redis and SQL Server in one job and uploads `batch-proof.md` and `batch-proof.json`. The write-up is `docs/benchmarks/batch-proof.md`.

The sample is dotnet/docs, repo https://github.com/dotnet/docs.git, pin `82937f4b2a89a5a160719ada30fe4cdab947907a` (2026-11-06), path `docs/**/*.md`. The run takes 40 files at seed 2026, then the first 800 chunks. License CC-BY-4.0, Creative Commons Attribution 4.0 International, https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE. Attribution: dotnet/docs by Microsoft, pin 82937f4b2a89a5a160719ada30fe4cdab947907a, used under CC-BY-4.0 (https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE). The report publishes counts and metrics only. The clone is not part of this repo, and chunk text is not written out.

The verified run is GitHub Actions run 48790710936, commit `f2b4259`, on 2026-12-11. The figures are copied from that run's `batch-proof.md` artifact and are not rounded. Each store ran batch sizes 1, 32 and 256. Each pair is the single call, then the batch. On every store, claimed is 731/731 at batch size 1, 731/746 at 32, and 731/763 at 256. Committed is 731/731. Skipped is 69/69. Every store reports identical committed rows 731/731, mismatch 0, no committed chunk without a claim, and leftover claims 0. `WritePathInvariant` seeds 1, 2 and 3, and the retries, passed on every store. The overall result is pass.

SQLite claim transactions are 800/800 at batch size 1, 800/25 at 32, and 800/4 at 256. Redis claim round trips are 1340/1340, 1340/85 and 1340/56. SQL Server claim round trips are 4464/3663, 4464/150 and 4464/111. In memory claim round trips stay 800/800, because a batch there is still one call after another. Commit round trips do not fall the same way, because the near-duplicate check inside the commit batch is still one chunk at a time. Median and p95, in milliseconds per chunk and per batch, are in `docs/benchmarks/batch-proof.md`, with the runner, the .NET runtime and the client versions. A later run writes a new artifact. It does not edit that page.

### Evidence
`docs/evidence.md` is the index of the public proofs. For each dataset it records the source, the pin, the license, the license URL and the attribution. It maps each invariant to the test that checks it, and to `.github/workflows/ci.yml` or `.github/workflows/batch-proof.yml`. The four-store figures on that page are this same run, 48790710936. The other pages under `docs/benchmarks/` are one-machine runs. They are not rows from that run. Counts and timings only. No chunk text is copied there.

### README
The README Guarantees section describes this write path. SQLite keeps a claim batch and an exact row commit batch to one transaction. Redis keeps them to one script per chunk of one scope. SQL Server keeps them to one transaction per chunk and takes locks in one order: scope rows by scope name, then exact rows by hash. The architecture diagram above that section shows the steps around those calls: claim, embed and vector write, commit, and the expired-claim sweep. The table adds the 0.5.1 rows and names the contract test for each one. Those rows check counts. The timings stay in the batch proof.

## 0.5.0 - 2026-12-03

### Resumable erasure
Erasure by subject, document, source or chunk id now stores a plan before it deletes anything. The plan freezes the chunk ids, documents and subject id it captured. While that plan is unfinished, a revision that would write one of them back is refused. Deletes run in batches, and each finished batch is written back to the plan. If the vector store throws, or the process stops, the plan is still there. `ListIncompleteErasuresAsync` finds it, and `ResumeErasureAsync` continues with the chunks that are left. `ConfirmErasureAsync` marks the plan finished, writes the audit event, and signs the HMAC-SHA256 receipt only after every planned delete has succeeded. Resuming or confirming a finished plan returns that same receipt and does not delete again. `EraseAsync`, `EraseChunksAsync`, `EraseTextAsync`, `EraseFindingsAsync` and `EraseSubjectAsync` run the three steps themselves. In memory, SQLite, Redis and SQL Server all store the plan. An existing SQLite or SQL Server database gains the plan tables the next time it is opened.

### Expired claims
`ListExpiredClaimsAsync` and `RemoveExpiredClaimAsync` read and drop pending claims whose lease has ended. `ChunkIngestor.SweepExpiredClaimsAsync` deletes those chunk ids from `IVectorSink` first, and drops the claim only after that delete succeeds. A committed chunk, and a claim that is still inside its lease, are left alone. If the vector delete fails, the claim stays so the sweep can be tried again.

### Key versions on receipts
`IKeyProvider.GetVersionAsync` loads a scope key by version, including one that is no longer current. `LocalWrappedKeyProvider.RotateAsync` and `AzureKeyVaultKeyProvider.RotateAsync` save the next version and keep the previous wrapped record. `ErasureReceipts.VerifyAsync` checks a receipt with the key version written on it, so a receipt signed before rotation still verifies. `VerifyErasureReceiptAsync` does the same. Rotation does not rewrite chunk ids or fingerprint rows. A scope that already has rows stays on the key version of those rows.

### Lease renewal
A claim now carries a lease token. `TryRenewLeaseAsync` extends that claim only when the token still matches. Commit and release do the same when a token is passed, so a worker that lost the lease cannot clear a newer one. SQLite and SQL Server add a `lease_token` column to an existing exact table. The ingestor renews claims while embedding, at one third of the lease, unless `Store.AutoRenewLeases` is set false.

### Concurrent near duplicates
A commit that is going to add a chunk to the near indexes checks SimHash and MinHash in the same step that makes the hash final. When another worker has already committed a near duplicate in that scope, the claim is released and `CommitResult.NearDuplicateOf` names the chunk that won. The ingestor deletes the vector it wrote for the loser and counts the chunk as a duplicate. A lease token that does not match is still `NotHeld`. The check uses the same guards and the same MinHash confirmation as the pipeline. The Flag policy stores both chunks. No table change is required.

## 0.4.0 - 2026-12-01

### SQL Server
`Rechunk.Storage.SqlServer` stores fingerprints, document revisions, the audit log and its outbox, dead letters, the subject index, and wrapped scope keys in SQL Server or Azure SQL. Tables are created in the `rechunk` schema unless you set another name, or you turn creation off and run docs/sqlserver-schema.sql yourself. `AddRechunkSqlServer` registers all six stores. `AddSqlServerFingerprints`, `AddSqlServerRevisions`, `AddSqlServerDeadLetters`, `AddSqlServerAudit`, `AddSqlServerSubjects` and `AddSqlServerWrappedKeys` each replace only their own store. The tables do not use foreign keys, so any one of them can sit next to SQLite, Redis or memory. The subject index stores keyed ids, not the values they were made from, and erase by subject still returns a signed receipt.

### .NET 8 and .NET 10
The libraries and the tests build for net8.0 and net10.0.

### Public data benchmarks
`benchmarks/Rechunk.RealData` downloads pinned public sets and prints Before Rechunk and After Rechunk counts for docs, healthcare, finance, and insurance. The files stay in the temp folder. The write-ups are in docs/benchmarks/.

## 0.3.0 (2026-11-24)

Subject index, an access report, and erase by subject with a signed receipt. A scope with no key provider stays as it was in 0.2. See docs/how-it-works.md.

### Subject index
Chunks can be linked to the people they are about. The stored id is an HMAC under the scope key. The value is not stored.

### Access report
`AccessReportAsync` returns counts, sources, documents, revisions and dates for one subject. The value and the chunk text are not in the report or the audit line.

### Erase by subject
`EraseSubjectAsync` removes the linked chunks, including near copies that point at them, and returns one signed receipt. `VerifyErasureReceiptAsync` rejects a receipt whose fields were changed. The value and the chunk text are not in the receipt. The receipt does not delete vectors in your store. Delete the chunk ids from the receipt there yourself.

### Upgrading from 0.2

1. Existing SQLite files gain the `rechunk_subject` table the next time they are opened. `SqliteDatabase.Migrate` creates it. Nothing else in the schema has to be rewritten.
2. A scope with no key provider is unchanged. The subject index, the access report, and erase by subject are not available for that scope.
3. No public API was removed or renamed. Callers of 0.2 keep working.

## 0.2.1 (2026-11-15)

### Key Vault key provider
`Rechunk.Keys.AzureKeyVault` wraps each scope key with a key that stays in Azure Key Vault. The wrapped bytes and the vault key id and version are stored in the existing wrapped key store. Unwrap uses the recorded version, so a later vault key still opens old records while that version can unwrap. See docs/keyed-ids.md.

Existing SQLite files gain three nullable columns on the wrapped key table the next time the database is opened.

## 0.2.0 (2026-11-15)

Keyed ids for a scope that has a key provider. Stores that do not set a provider keep the 0.1 behavior. See docs/keyed-ids.md and docs/threat-model.md.

### Keyed ids
When a key provider is set, chunk ids on the write path are HMAC-SHA256 of the cleaned-text digest, under a random key for that scope. The id starts with `k2.`. The same text in another scope gets another id. Exact and near matches stay inside the scope. Fingerprint rows in memory, SQLite and Redis record hash version 2 and the key version. A scope that already has the other version refuses the write. With no provider, ids stay the hex digest.

### Wrapped keys
`SqliteWrappedKeyStore` keeps each scope key as AES-GCM ciphertext in the SQLite file. The wrapping key is supplied by the caller and is not stored. A later process that opens the file with the same wrapping key gets the same scope key. A wrong wrapping key fails and does not replace the row. A backup of the file still has the wrapped keys.

### Migration
`KeyedIdMigrator` rewrites one scope from digest ids to keyed ids. It does not run unless you call it. A dry run reports counts and the old id to new id map. The real run saves one row at a time, so a stopped run can continue. Writes to that scope are refused until it finishes. The scope version becomes 2 only at the end. A wrong wrapping key fails before anything is marked. The id map is how you update a vector store. Rechunk does not own those vectors.

### Signature encryption
With a key provider, SimHash and MinHash payloads in SQLite and Redis are AES-GCM ciphertext. The data key is derived from the scope key with its own label. A tampered payload, or one moved to another row or field, does not open. Migration encrypts the payload as it rewrites a row. The in memory indexes are not encrypted.

### Threat model
docs/threat-model.md says what a database file, a backup, Redis, and process memory expose, and what they do not.

### Upgrading from 0.1

1. Keep a 32 byte wrapping key outside the database. Create the scope key with `LocalWrappedKeyProvider` and, if the key should survive a restart, `SqliteWrappedKeyStore`.
2. Pass that provider to the pipeline and to the fingerprint store. Do this for a scope that already has rows only when you are ready to migrate it.
3. Call `KeyedIdMigrator.RunAsync` with `MigrationRun.DryRun` set. Read the counts and the `OnMapped` pairs.
4. Run it again without the dry run. The scope refuses fingerprint writes and revision commits until the run finishes.
5. Update ids in your vector store from `OnMapped`. Rechunk does not write those vectors.
6. A store with no provider is unchanged. A scope that still has digest rows refuses keyed writes. A scope that has been migrated refuses digest writes.
7. If you implemented `IFingerprintStore` or `IFingerprintBackend` yourself, add `ListOwnedHashesAsync` and `FindHashByTextIdAsync`. Deletes of keyed ids use them, because the id is no longer the digest.

### Known limits

- The exact digest is still the lookup key. Someone with the database can test a guessed text against that column.
- In memory indexes keep signatures in process memory.
- There is no key rotation and no Key Vault provider. A Key Vault provider is planned for 0.2.1.
- A backup or a copy of the file still has the wrapped key and the ciphertext. Deleting a row is not secure erase.
- Audit rows and dead letters keep their old ids. A dead letter can still hold text if that option is on.
- A scope that is already on version 2 is not migrated again.

SQL Server, lease renewal and the other items that used to be listed here have moved to later versions. See ROADMAP.md.

## 0.1.0 (2026-11-07)

First NuGet release.

### Dedup before embedding
Each chunk is checked by exact hash, then SimHash, then MinHash with LSH. Only new content reaches the embedder, which cut embedding calls by 21.6% on a dotnet/docs sample.

### Revision tracking
When a document changes, only the chunks whose text changed get embedded again, and stale vectors are removed.

### Shared store for stateless workers
SQLite or Redis keeps track of what has been seen, with leases, pending then commit writes and a dead letter queue. Azure Functions and other stateless workers never embed the same chunk twice.

### PII scan, audit trail and erasure
Chunks are scanned before fingerprinting, and you can flag, mask or block them. Every decision goes into an audit trail, and erasure removes chunks and vectors together and leaves a receipt.

### Packages
- Rechunk: the core library
- Rechunk.Storage.Sqlite and Rechunk.Storage.Redis: the shared fingerprint store
- Rechunk.VectorData: a writer for Microsoft.Extensions.VectorData collections
- Rechunk.SemanticKernel: registers Rechunk on a kernel builder
- Symbol packages and SourceLink for debugging

Rechunk.Extensions.AI is not in this release. Its wrapper still forwards every input to the inner generator.
