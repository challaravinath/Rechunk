# Shared store and dead letters

This page is about running Rechunk in more than one process, for example queue triggered Azure Functions or containers that scale out, and about what happens to a chunk that keeps failing.

## The problem

The default indexes live in the memory of one process. Two workers that get the same chunk at the same time both think it is new, both embed it and both write a vector. And if a worker marks a chunk as seen and then fails before its vector is written, the chunk is never embedded, because the next attempt is told it is a duplicate.

The shared store fixes both. It is one place for the exact hashes, the SimHash band index and the MinHash LSH index, and a chunk goes through a short lifecycle in it.

## The lifecycle

1. **Claim.** The pipeline asks the store for the chunk's hash. The store records it as pending, with a lease and a lease token, and says who owns it. This is atomic, so if 64 workers claim the same hash at once exactly one of them wins. Pass that token to renew, commit and release.
2. **Write.** The winner embeds the chunk and writes the vector.
3. **Commit.** After the vector write worked, the winner commits the claim. Now the hash is final and the chunk is in the near duplicate indexes.
4. **Release.** If the work failed, the winner releases the claim. The pending row goes away and the next attempt can take it.

What a caller sees when it claims a hash:

| Status | Meaning |
| --- | --- |
| Claimed | The hash was new. It is yours until the lease ends. |
| Renewed | You already held it (same holder), the lease was extended. This is what makes a retry safe. |
| TakenOver | Someone else held it but their lease had run out, so you have it now. |
| AlreadyCommitted | A vector for this text is stored already. The chunk is a duplicate. |
| InFlight | Someone else holds it and the lease has not ended. Come back later. |

The holder is a name you pass in for one piece of work. The queue message id is a good one: if the message is delivered again after a crash or a timeout, the retry has the same holder and gets its claims back right away instead of waiting for the lease.

Things that follow from this:

- A failed chunk is never marked as seen. A pending claim is invisible to the duplicate checks, and a released claim leaves nothing behind.
- If a worker dies without releasing, nothing is stuck for good. The lease runs out and another worker takes over.
- Commit is safe to call twice. A worker that crashed halfway through a commit (the hash is final but the near index entries were not written) repairs it when the same commit is repeated.
- A worker whose lease ran out and was taken over gets `NotHeld` when it tries to commit, so two workers can not both finish the same chunk. If nobody took the hash over, the original holder can still commit after its lease ended.
- If the worker dies after the vector upsert and before commit, the pending row and the vector are both still there. `ChunkIngestor.SweepExpiredClaimsAsync` lists claims whose lease has ended, deletes those ids from the vector store, and drops the claim only when that delete succeeds. A failed delete leaves the claim, so the next sweep can try again. A committed row is not deleted, and a claim that is still inside its lease is not listed.

## Near duplicates

The near duplicate stages only know about committed chunks. A chunk that is still pending is not a match, so two workers can both pass the check and both embed. The commit looks again, in the same step that makes the hash final and writes the near index. Exactly one of those workers inserts the chunk. The other releases its claim and is told which committed chunk won. The ingestor deletes the vector it wrote for the loser and reports the chunk as a near duplicate. A lease token that does not match is still a lost claim, even when a near duplicate is already committed. Chunks in different scopes never match. With the Flag policy both copies are stored.

Inside one batch the pipeline still catches a near duplicate of a chunk that is pending in that same batch. The second chunk waits for the first. It is committed after the first commit, and released if the first one was not stored.

## Using it

With dependency injection:

```csharp
services.AddRechunk(o =>
    {
        o.SimHash.Enabled = true;
        o.MinHash.Enabled = true;
        o.Store.LeaseDuration = TimeSpan.FromMinutes(5);   // longer than your slowest embed plus write
        o.Failures.MaxAttempts = 3;
    })
    .AddRedisStorage("localhost:6379");     // or .AddSqliteStorage("Data Source=rechunk.db")

// in the worker, with the queue message id as the holder
var result = await ingestor.IngestAsync(new IngestRequest(tenant, documentId, chunks, Holder: message.Id));
```

`AddRedisStorage` and `AddSqliteStorage` replace the in memory store and dead letter store that `AddRechunk` registers. `UseInMemoryFingerprintStore()` gives you the store interface with the in memory data, which is what you want in tests and in a single process.

Without dependency injection:

```csharp
var options = new RechunkOptions();
options.SimHash.Enabled = true;
options.MinHash.Enabled = true;

var store = new BackedFingerprintStore(new SqliteFingerprintBackend("Data Source=rechunk.db"), options);
var pipeline = RechunkPipeline.CreateBuilder()
    .UseSimHash().UseMinHash()
    .UseFingerprintStore(store)
    .Build();
```

The store and the pipeline have to use the same SimHash and MinHash settings, otherwise they build different bands. Here both use the defaults. If you change a setting, change it on both (`Configure` on the builder takes the same options object). With dependency injection this is automatic.

To claim chunks yourself, give the pipeline a holder:

```csharp
var report = await pipeline.DeduplicateAsync("tenant", chunks, new DedupClaimOptions("message-123"));
// every Unique decision has a Claim. After the vector write: store.CommitAsync(claim.ToCommit()).
// If the write failed: store.ReleaseAsync(claim.ToRelease()).
```

Most callers should use `ChunkIngestor` instead, which does all of that.

## ChunkIngestor

`ChunkIngestor.IngestAsync` takes an `IngestRequest` (scope, document, chunks and a holder), and runs claim, embed, vector write and commit. It returns how many chunks were stored, how many were duplicates, how many are in flight on another worker and which chunks were dead lettered.

Retries: the whole batch is tried first. If that fails, each chunk is tried alone, so one bad chunk does not hold back the rest. A chunk gets at most `Failures.MaxAttempts` tries in total (the batch try counts as the first), with `Failures.RetryDelay` before the second try, multiplied by `Failures.RetryBackoff` for each try after that. The default is three tries, one second, doubling.

If a chunk is out of tries it goes to the dead letter store and its claim is released.

Cancellation: if the token is cancelled the claims are given back before the exception leaves, so a cancelled run does not hold chunks until the lease ends.

## Dead letters

A dead letter has the chunk id, the scope, the document, the position of the chunk in the document, the stage that failed (`Dedup`, `Embed`, `VectorWrite` or `Commit`), a reason, the number of attempts and the time.

- **No chunk text by default.** Chunk text can be personal data, so it is left out. The reason is the exception type and a shortened message (300 characters by default, `Failures.MaxReasonLength`), and if the message repeats the chunk text, that part is replaced. Set `Failures.StoreTextInDeadLetters` if you want the text kept so replay does not need to go back to the source.
- **One record per chunk.** The record id comes from the scope and the chunk id. A message that is delivered again and fails again updates the record and does not add a second one. The same text in two documents of one scope is one record, and it shows the last document that failed.
- **List and replay.** `IDeadLetterStore.ListAsync` takes a `DeadLetterQuery` (scope, stage, chunk, document, skip and take) and returns the oldest first. `ChunkIngestor.ReplayAsync` runs the matching records through the ingest again. A record that works is removed. One that fails again is updated with the new stage and reason and the attempts added up. One whose chunk another worker is handling right now is left alone and counted as deferred. If the text was not stored, pass a `textSource` that loads the chunk from your own storage, and a record without text is skipped when there is none.

### Queues and poison messages

A queue has its own idea of a failed message: after a number of deliveries it moves the message to a poison queue. That is a different thing from a dead letter, and the sample keeps them apart:

- A chunk that failed for its own reasons (the embedding service rejects it, the vector store times out again and again) becomes a dead letter. The function still returns normally, because the rest of the message is fine and was stored. Nothing is lost, the record says what to look at.
- A message with chunks that are in flight on another worker throws, so the queue shows it again later. By then the other worker has usually finished and the chunks are duplicates.
- A function that keeps throwing for any other reason ends in the poison queue after `maxDequeueCount` deliveries, as usual.

`samples/Sample.AzureFunction` has this, and a second function that replays dead letters when a message arrives on a queue.

## Backends

| | In memory | SQLite | Redis |
| --- | --- | --- | --- |
| Package | Rechunk | Rechunk.Storage.Sqlite | Rechunk.Storage.Redis |
| Shared between processes | no | on one machine, through a file | yes |
| Atomic claim | a lock | `BEGIN IMMEDIATE` transaction | Lua script |
| Survives a restart | no | yes | depends on how Redis persists |
| Good for | tests, one process | one machine, local development | several instances |

In memory, SQLite and Redis get the same test suite (`FingerprintStoreContract`, `DeadLetterStoreContract`, `RevisionStoreContract` and `ErasurePlanContract` in the test project). SQL Server runs that suite too, and the audit log suite. The near duplicate logic is written once in the core library. A backend only stores the exact hash rows and some opaque rows under band keys, so the backends do not each need their own idea of what a near duplicate is.

### SQLite

Tables are created on first use: `rechunk_exact`, `rechunk_band_entry`, `rechunk_band_key` and `rechunk_dead_letter`, plus `rechunk_doc`, `rechunk_doc_chunk`, `rechunk_ref` and `rechunk_alias` for revisions (see [revisions.md](revisions.md)), and `rechunk_erasure_plan`, `rechunk_erasure_chunk` and `rechunk_erasure_doc` for erasure plans (see [erasure.md](erasure.md)). A database made by an older version gets the new `language` column on its dead letters, a `lease_token` column on `rechunk_exact`, and the erasure plan tables, when it is opened. `SqliteFingerprintBackend.SchemaSql` has the statements if you prefer your own migrations. The database is put in WAL mode.

SQLite lets one writer at a time in, so many workers on one file wait for each other (the connection default is a 30 second busy timeout). That is fine for one machine and a modest rate. Use a file, not `:memory:`, because every call opens its own connection.

### Redis

Needs Redis 5 or newer (Lua scripts). Keys start with `KeyPrefix` (`rechunk` by default), so the database can be shared with other things. The scope of a key is in a hash tag, so all keys of one scope sit on the same slot in Redis Cluster and the scripts can touch several of them at once. Dead letters use one tag for all of them because they are listed across scopes.

Lease times are stored as unix milliseconds. Dead letters are sorted sets scored by failure time. Listing with a filter on stage, chunk or document reads the matching range and filters in the client, which is fine for the size a dead letter store normally has and slow for a very large one.

## SQL Server

`Rechunk.Storage.SqlServer` keeps fingerprints, revisions, the audit log, dead letters, the subject index, wrapped scope keys and erasure plans in SQL Server or Azure SQL. The first call creates the tables in the `rechunk` schema. Set `CreateTables` to false and run [sqlserver-schema.sql](sqlserver-schema.sql) when a DBA owns the database. An exact table from an older version gains `lease_token` when that script runs, and the erasure plan tables are created if they are missing.

A claim locks the exact hash row with `UPDLOCK` and `HOLDLOCK`. A revision commit takes an exclusive application lock on the document, then locks the chunk rows it changes in name order. Subject link and unlink take an exclusive application lock on that chunk. An audit append and a dead letter write lock the one row they change, so two writers of different ids do not block on a range over the whole table.

The stores do not reference each other. `AddRechunkSqlServer` registers all six, and each store has its own method when you want to mix it with SQLite, Redis or memory. A connection factory is there for a connection that carries an Entra token. Transient Azure SQL errors and deadlocks are tried again. Connection strings, a login that cannot create tables, and mixing stores are in [sqlserver.md](sqlserver.md).

## Limits and things to know

- **Clocks.** Leases use the clock of the worker that claims or checks them. Keep the lease much longer than the difference between your workers' clocks. Five minutes is a safe default for NTP synced machines.
- **Renewal.** While `ChunkIngestor` is embedding, it renews each claim it holds. The gap is one third of the lease unless you set `Store.LeaseRenewInterval`. Set `Store.AutoRenewLeases` to false to leave that to the caller. `TryRenewLeaseAsync` extends the lease only when the lease token still matches. Commit and release do the same when you pass the token, so a worker that lost the lease cannot clear a newer claim. If you leave the token out, the store still matches on holder and chunk. A worker whose lease ran out can still commit if nobody took the hash over, and gets `NotHeld` (counted in `IngestResult.LostClaims`) if somebody did. Writing the same vector twice is harmless because ids come from the text and the upsert replaces.
- **A vector can exist without a commit.** If the vector is written and the commit then fails for good, the chunk is dead lettered and its claim is released. The vector stays. Replay writes the same id again and commits it.
- **Cross worker near duplicates** can both be embedded. The commit keeps one of them, and the ingestor removes the other vector. The exact stage has no such gap. See the section above.
- **Dry run** with a shared store claims nothing and writes nothing, same as before.
- **Redis Cluster** is designed for through the hash tags but has only been tested on a single Redis.
- **Scripts** are sent with `EVAL`. `EVALSHA` caching would save some bandwidth and is not done.
