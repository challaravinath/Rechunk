# Rechunk

Rechunk is a .NET library that sits between your chunker and your embedder and decides which chunks are new, which are repeats, and which old vectors to drop.

[![NuGet](https://img.shields.io/nuget/v/Rechunk.svg)](https://www.nuget.org/packages/Rechunk) [![CI](https://github.com/challaravinath/Rechunk/actions/workflows/ci.yml/badge.svg)](https://github.com/challaravinath/Rechunk/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## Why Rechunk

Chunkers split text. Vector stores store vectors. Neither checks a chunk before you pay to embed it, so most pipelines embed every chunk on every ingest, keep near copies as separate vectors, have no safe shared state for stateless workers, and leave PII, audit and erasure to the team.

- A later ingest embeds only chunks whose text changed. A paragraph that moved keeps its vector. Chunks that no document still uses are deleted.
- SHA-256 drops exact repeats. SimHash and MinHash, off until you enable them, drop boilerplate and small edits before the embedder.
- SQLite or Redis holds the fingerprints for every worker. A chunk is claimed, then committed only after the vector write. A lease covers a dead worker. A chunk that keeps failing is a dead letter and can be replayed.
- PII is scanned before fingerprinting and can be flagged, masked or blocked. The audit log records the decision and never the text or the secret. Erasure removes the vectors and the fingerprints and leaves a receipt of counts.

How a chunk moves through that is in [docs/how-it-works.md](docs/how-it-works.md).

## Benchmarks

None of these runs scores answer quality. The new runs use a counter in place of an embedding model, so the times are the pipeline and the store.

| Industry | Dataset and report | Before Rechunk | After Rechunk | Limits and notes |
| --- | --- | --- | --- | --- |
| Docs / Knowledge bases | [dotnet/docs (400 files, 3 stores)](docs/benchmarks/docs-stores.md) | 8,026 chunks embedded | 6,543 embedded, 1,483 skipped (18.5%), same counts on SQLite, Redis, and SQL Server | Counter embedder. SQL Server writes one row at a time, so it is slower. |
| Docs / Knowledge bases | [dotnet/docs (second commit)](docs/benchmarks/docs-stores.md) | 8,026 re-embedded, 0 orphan ids | 9 embedded, 8,017 unchanged skipped, 9 exact orphan ids returned in 314 ms | SQLite. Same 400 files, 3 weeks later. |
| P&C Insurance | [GNOTHEIA v2 (2,305 claims)](docs/benchmarks/insurance.md) | 25,341 documents embedded, no claimant erasure | 2 exact skips. Erasing all 100 claimants removed all 27,644 stored chunks, 0 leftover, 100 verified receipts | Synthetic placeholder names, not a PII detection test. |
| Healthcare | [Synthea 10K (400 patients)](docs/benchmarks/healthcare.md) | 20,752 chunks embedded, no patient erasure | Access reports 5.15 ms median. Erasing all 400 patients removed all 20,752 chunks, 0 leftover, 400 verified receipts | Built-in rules found 0 PII. Synthea uses 999- SSNs, and the rules do not detect names or streets. |
| Finance | [Gretel English (26,019 docs)](docs/benchmarks/finance.md) | 118,965 labeled PII spans stored as written | 6,528 spans caught by built-in rules: 94% of emails, 94% of IBANs, 88% of SSNs | Names, companies, and streets need a detector of your own. 5,164 email findings were not on a labeled span. |

Every run above is reproducible with [benchmarks/Rechunk.RealData](benchmarks/Rechunk.RealData) against pinned public downloads (SHA-256 verified, no datasets committed).

Earlier .NET 8 baselines: [dotnet/docs, 2,500 files](docs/benchmarks/dotnet-docs.md) skipped 11,675 of 54,085 chunks (21.6%). [PAWS, 8,000 pairs](docs/benchmarks/paws.md) had precision 82.9% and recall 1.0%.

Made up text is in [docs/benchmarks/synthetic.md](docs/benchmarks/synthetic.md).

## Install

```
dotnet add package Rechunk
dotnet add package Rechunk.Storage.Sqlite
dotnet add package Rechunk.Storage.Redis
dotnet add package Rechunk.VectorData
dotnet add package Rechunk.SemanticKernel
dotnet add package Rechunk.Keys.AzureKeyVault
```

Version 0.3.0 is the current set of packages. They are published when the v0.3.0 tag is pushed. The API can still change before 1.0. Rechunk.Extensions.AI is not published. Rechunk.Storage.SqlServer is planned for 0.4.0 and is not on NuGet yet, so it is not in the commands above. With a key provider, 0.3.0 can report and erase what a scope holds about one person. The erase returns a signed receipt.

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
| Rechunk.Storage.SqlServer | Fingerprints, revisions, audit, dead letters, the subject index and wrapped scope keys in SQL Server or Azure SQL. Planned for 0.4.0, not on NuGet yet. |

## Repository layout

```text
src/
  Rechunk.Core/                  Pipeline, dedup, revisions, PII, subject index, audit, DLQ
  Rechunk.Storage.Sqlite/        SQLite store for single-node persistence
  Rechunk.Storage.Redis/         Redis store for shared multi-worker state
  Rechunk.Storage.SqlServer/     SQL Server and Azure SQL store (planned for 0.4.0)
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

[How it works](docs/how-it-works.md), [stages](docs/stages.md), [shared store](docs/shared-store.md), [revisions](docs/revisions.md), [languages](docs/languages.md), [audit, PII and erasure](docs/audit-pii-erasure.md), [threat model](docs/threat-model.md).

## Roadmap

0.3.0 is shipped. Next is SQL Server. Lease renewal and the rest are later.

The list is in [ROADMAP.md](ROADMAP.md).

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
