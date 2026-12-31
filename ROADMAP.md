# Roadmap

This is the list of what I am planning to build as part of Rechunk, in order, by version. It has no specific dates. Each version is a set of small iteration, and each has its own pull request with tests, docs and a changelog entry. Plans can change, and when they do this file changes with them.

## The gap

AI systems now keep copies of company and customer data as chunks and vectors. Very few teams can say what their AI holds, where each piece came from, or show that something has really been removed.

- Vectors are treated as a by-product, but they often carry personal data. A deletion request reaches the database, the files and the caches, and the vector store gets forgotten.
- Deleted does not always mean gone. Many vector stores delete softly, and snapshots or copied dev databases are often outside the deletion process.
- Copies spread. A quoted or slightly edited copy of the same text gets a different id, so deleting the original misses it.
- Agents make it worse. They save their own memories from conversations, so personal data gets stored without anyone deciding to store it.

There are good tools to load data into AI memory, and good tools to run deletion requests across business systems. What is missing is the piece in between: something that knows what each chunk is, whose data is in it and where its copies went, and can show it was removed. That is the space Rechunk is built for. Skipping work on unchanged and near duplicate chunks is a useful benefit along the way.

## Principles

- If in doubt, Rechunk embeds twice rather than merge two texts that are different.
- Nothing Rechunk stores or emits lets someone confirm a guessed text without the scope key.
- The audit trail never stores chunk text or the values it finds.
- Every benchmark says what it does not measure.
- Erasure removes what Rechunk stored. Whether that meets a legal obligation is for the user's own legal advice.
- No usage data is sent anywhere. Metrics stay in the user's environment.
- The core stays open source under MIT.

## Shipped

### 0.1.0
Exact, SimHash and MinHash dedup before embedding, revision tracking, a shared store on SQLite or Redis with leases and dead letters, PII scanning with flag, mask and block, an audit trail and erasure with receipts. See CHANGELOG.md.

### 0.2.0
Keyed chunk ids when a provider is set, wrapped scope keys in SQLite, an opt-in migration from 0.1 stores, encrypted SimHash and MinHash payloads in SQLite and Redis, and a threat model page. Stores with no provider stay as they were in 0.1. See CHANGELOG.md.

### 0.2.1
`Rechunk.Keys.AzureKeyVault` wraps scope keys with a Key Vault key. The vault key stays in the vault. The local wrapped provider stays for callers who hold a wrapping key themselves. See CHANGELOG.md.

### 0.3.0
A subject index of keyed ids, an access report of counts, sources and dates, and erase by subject with a signed receipt. Near copies that point at an erased chunk are removed from Rechunk's stores. The receipt does not delete vectors in the caller's store. Scopes with no key provider stay as they were in 0.2. See CHANGELOG.md.

### 0.4.0
SQL Server and Azure SQL parity in `Rechunk.Storage.SqlServer`: fingerprints, revisions, the audit log, dead letters, the subject index, and wrapped scope keys. The libraries and the tests build for .NET 8 and .NET 10. Reproducible public-data and compliance benchmarks are in `benchmarks/Rechunk.RealData`, with the write-ups in `docs/benchmarks/`. See CHANGELOG.md.

### 0.5.0
Lease renewal with fencing tokens, lock-free concurrent near-duplicate winner checks across all four stores, atomic resumable erasure (freeze, delete, then sign), expired pending-claim sweep against the vector sink, and historical key-version lookup on `IKeyProvider` so rotated keys still verify older receipts. Added the updated architecture diagram and initial Guarantees table in the README. See CHANGELOG.md.

### 0.5.1
Batch claim, commit and band lookup on memory, SQLite, Redis and SQL Server. Memory runs a batch as one call after another. SQLite, Redis and SQL Server each run a claim batch, a band lookup, and an exact row commit batch as their own batch. One CI job times all four stores and records median, p95 and the runner. The write-up is `docs/benchmarks/batch-proof.md`. Dataset sources, pins, licenses and the invariant-to-test map are in `docs/evidence.md`. See CHANGELOG.md.

## Planned

### 0.6.0 Real-process chaos runner and shared invariant checker
- Multi-process kill -9 chaos runner against Docker Redis and SQL Server via GitHub Actions, logging --seed and the exact fault schedule on every run.
- Covers crash after vector upsert before commit, concurrent near-duplicate clusters with an explicit similarity threshold, and erasure races (no receipt before confirmed delete, idempotent resume, and concurrent ingest blocked during freeze).
- One shared post-run invariant checker after every chaos run: 1:1 bijection between sink vectors and committed records, zero remnants for erased subjects, every receipt verifies, and an audit-log scan for raw test PII.
- Updates the README Guarantees table with live chaos test links.

### 0.6.1 Infrastructure and security fault proofs
- Mid-run Docker Redis and SQL Server restarts, not only sink failures.
- Container clock skew tests proving leases expire by the store clock rather than worker wall clocks.
- Mid-run HMAC key rotation verifying that earlier receipts still validate.

### 0.6.2 Fault injection for claims, leases and erasure, and stale-citation proof
- Fault injection for claims, leases and erasure. The seeded `FaultSchedule` in `tests/Rechunk.Chaos/`, which is part of 0.6.0, already schedules kills and delays around the vector upsert, so this step adds faults on claims, leases and erasure.
- Real-data stale-citation prevention proof and answer-quality check so dedup and masking do not quietly hurt retrieval.

### 0.6.3 Multi-subject erasure and full-store PII scan
- Multi-subject erasure proof on synthetic overlapping documents, where several subjects share some documents and each has documents of their own.
- Extends the 0.6.0 audit-log PII check with Gretel labelled spans scanned across the stores as well as the audit log.

### 0.7.0 Live vector stores and retention
- Sinks for Azure AI Search, pgvector, and Qdrant tested against live containers.
- Deletion checks assert stored counts (Qdrant point count, pgvector row count) alongside re-querying so deleted vectors are gone from storage, not only filtered from search.
- Retention by purpose: every chunk carries a purpose and an expiry, and a sweeper erases expired chunks with receipts.
- The Microsoft.Extensions.VectorData sink and the storage-level deletion checks are also the groundwork for agent memory in 1.0.0.

### 0.8.0 Sidecar server and webhook security
- Docker Rechunk.Server exposing the same core over HTTP with authentication.
- Signed erasure webhooks with signature verification so privacy request tools can drive Rechunk safely.

### 0.8.1 Python SDK and ingestion adapters
- Python client and adapters for LangChain and LlamaIndex with end-to-end tests covering safe, idempotent plan, delete, and confirm retries.

### 1.0.0 Agent memory and stable release
- Governance for vector-backed agent memory, through Microsoft.Extensions.VectorData and Microsoft Agent Framework context providers. A memory stored in a vector collection is treated like a chunk: it goes through the same write path, is linked to its subjects in the subject index, and is erased by subject with the existing erasure plans, across the registered memory collections. The stores stay the ones Rechunk already has.
- The receipt is signed with the existing key provider and lists what was removed, what is still pending, and what is not covered, such as copies written outside the registered paths.
- The guarantees, in short: no memory linked to an erased subject is left in a covered collection, memories of other subjects stay, a plan that stopped resumes and finishes, and the receipt matches what was done. Each one gets a chaos proof run before the tag, like the versions before it.
- An MCP server, so an agent or a host can ask for an access report or an erasure.
- The notes behind this scope, what I read and what I found, are in [docs/research/agent-memory-erasure.md](docs/research/agent-memory-erasure.md).
- Stable public API, full XML docs, and stable stored formats.
- Security sign-off: written threat model review, automated dependency scanning, a published software bill of materials (SBOM), and an external security review.

### 1.x Agent memory, later parts
These are possible after 1.0.0. Each one goes ahead only if it still fits Rechunk's model when I get there.

- Rebuilding shared derived items, such as a summary built from more than one person's data. Rechunk would record which memories came from which, remove a derived item that belongs only to the erased subject, and ask a function the host supplies to rebuild one that is shared. Rechunk would not summarize anything itself.
- Adapters for memory engines that are not plain vector collections, such as Agent Memory for .NET and Mem0 through its API. The receipt would say what the engine itself keeps.

## Running through every version

These are part of every step, not a later phase.

- Responsible AI: PII detection tested across languages, including Indian scripts; benchmarks that show both savings and harm.
- Security: least privilege, no secrets in logs or dead letters, the threat model kept current.
- Analytics: decision metrics in the user's own environment, such as dedup rate, PII findings by type, erase duration and receipts issued, with OpenTelemetry once the service mode lands.
- Evidence: reproducible benchmarks in the repo, and a test for every claim.

## Not planned

A vector database, a chunker, a consent or request portal, or a general PII vault. Also extracting memories, summarizing, ranking, or retrieving them. Rechunk works with those, and with memory engines, rather than replacing them.

## Versions

Rechunk follows semantic versioning. Below 1.0, a minor release can change stored data or ids, and the changelog lists the migration steps. Releases are tagged on main and published to NuGet.
