# Rechunk.RealData

This program downloads pinned public files into the temp folder and runs them through Rechunk. Nothing from those downloads is committed.

## Batch write path

```
dotnet run --project benchmarks/Rechunk.RealData -c Release -f net8.0 -- --batch-proof
dotnet run --project benchmarks/Rechunk.RealData -c Release -f net8.0 -- --batch-proof --smoke
dotnet run --project benchmarks/Rechunk.RealData -c Release -f net8.0 -- --batch-proof --out /tmp/rechunk-batch-proof
```

`--batch-proof` ingests one corpus twice for each batch size (1, 32 and 256 by default). One pass calls `ClaimAsync` and `CommitAsync` one chunk at a time. The other calls `LookupBandsBatchAsync`, `ClaimBatchAsync` and `CommitBatchAsync`. It records median and p95 wall time per chunk and per batch, store round trips, and rows claimed, committed and skipped.

After each pair it checks three things. The two runs committed the same fingerprint rows. Every committed chunk had a claim. No pending claim is left that the expired claim sweep cannot clear. It then runs batch workers and single call workers together on a fresh store and checks `WritePathInvariant`. The seeds are printed and written into the summary.

InMemory and SQLite always run. Redis runs only when `RECHUNK_REDIS` is set. SQL Server runs only when `RECHUNK_SQLSERVER` is set. Otherwise the summary says not run.

```
RECHUNK_REDIS=localhost:6379
RECHUNK_SQLSERVER=Server=127.0.0.1,1433;User ID=sa;Password=Rechunk_test_123;TrustServerCertificate=True;Encrypt=True
```

`--smoke` uses a short slice, batch sizes 1 and 8, and one race seed. It runs InMemory and SQLite only, so it does not need those servers.

The default output directory is the temp `rechunk-realdata/batch-proof` folder. `--out` points somewhere else. The run writes `batch-proof.json` and `batch-proof.md`. Those files hold counts and timings. They do not hold chunk text. They name the dataset, the pin, the CC-BY-4.0 license, and an attribution line with a link to that license. The write-up is `docs/benchmarks/batch-proof.md`. The harness does not paste timings into that page.

GitHub Actions runs all four stores in one job: `.github/workflows/batch-proof.yml`. The job starts Redis and SQL Server, sets the two variables above, and uploads the two files.

The default corpus is 40 files from the pinned docs checkout, capped at 800 chunks. `--sample`, `--limit`, `--seed` and `--sizes` change that. `--limit 0` keeps every chunk of the sample. `--folder` reads markdown you already have, which is how the smoke test avoids a download.

Round trips come from the counting wrappers the storage tests use. SQLite counts statements (`SqliteCommandCounter`). Redis counts scripts and commands (`RedisRoundTrips`). SQL Server counts the server round trips reported on the connection (`SqlServerRoundTrips`). In memory has no wrapper. Its number is the claim calls and the commit calls, and a batch still runs those one after another.

`CommitBatchAsync` on the store still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have changed. The claim batch and the band lookup are the calls that share a round trip. A CI runner is noisy, and a local container is not tuned. The summary says that too.

## Dataset

| | |
| --- | --- |
| source | https://github.com/dotnet/docs.git |
| pin | `82937f4b2a89a5a160719ada30fe4cdab947907a` |
| pin date | 2026-11-06 |
| path | `docs/**/*.md` |
| license | CC-BY-4.0, Creative Commons Attribution 4.0 International |
| license text | https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE |

Attribution: dotnet/docs by Microsoft, pin 82937f4b2a89a5a160719ada30fe4cdab947907a, used under CC-BY-4.0 (https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE). The run publishes counts and metrics only.

The same pin, date and license constants live in `Pins.cs`. The file sample uses seed 2026, the same shuffle as the other docs run, then sorts the paths so the chunk order stays put. The harness clones the repo at run time. The clone is not part of this repo.

Other domains (`--docs`, `--healthcare`, `--finance`, `--insurance`, `--public`) are unchanged. Their pins are in `Pins.cs` and the write-ups are in `docs/benchmarks`.
