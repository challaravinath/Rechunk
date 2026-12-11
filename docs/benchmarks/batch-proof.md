# Batch write path

One proof compares single calls with the batch write path on the same chunks. InMemory and SQLite always run. Redis runs when `RECHUNK_REDIS` is set. SQL Server runs when `RECHUNK_SQLSERVER` is set. The GitHub Actions workflow runs all four in one job.

The proof does not score answer quality. The clock starts after the fingerprints are computed, so an embedder is not in the time.

## Data

| | |
| --- | --- |
| source | dotnet/docs |
| repo | https://github.com/dotnet/docs.git |
| pin | `82937f4b2a89a5a160719ada30fe4cdab947907a` |
| pin date | 2026-11-06 |
| path | `docs/**/*.md` |
| sample | 40 files, seed 2026, then the first 800 chunks |
| license | CC-BY-4.0, Creative Commons Attribution 4.0 International |
| license text | https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE |

Attribution: dotnet/docs by Microsoft, pin 82937f4b2a89a5a160719ada30fe4cdab947907a, used under CC-BY-4.0 (https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE). This report publishes counts and metrics only.

The harness clones that commit at run time. The clone is not part of this repo. The written report has counts, timings, round trips and check results. It does not include chunk text.

## What a run records

The runner section lists the OS, the CPU, the memory, the processor count, the .NET runtime, the SQLite, Redis and SQL client versions, and, on GitHub Actions, the runner name, OS, architecture and run id.

Each store is timed at batch sizes 1, 32 and 256. For the single-call pass and the batch pass, the report lists median and p95 milliseconds per chunk and per batch, store round trips, and the rows claimed, committed and skipped.

After each pair it checks that the two runs committed the same fingerprint rows, that every committed chunk had a claim, and that no pending claim is left that the expired claim sweep cannot clear. It then runs batch workers and single-call workers together and checks `WritePathInvariant`.

## Limits

These times are from one process on the machine that ran the proof. A CI runner is noisy, and a container started for the run is not tuned. The embedder is not in the clock. Each batch size uses a fresh store. The single path calls `ClaimAsync` and `CommitAsync` one chunk at a time, and looks up bands one fingerprint at a time. The batch path calls `LookupBandsBatchAsync`, `ClaimBatchAsync` and `CommitBatchAsync` for each group. `CommitBatchAsync` still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have changed, so that commit does not collapse to one round trip. The claim batch and the band lookup are the calls that do.

In memory has no statement counter. Its round trips are the claim calls and the commit calls, and a batch runs those one after another. SQLite round trips are statements. Redis round trips are scripts and commands. SQL Server round trips are the server round trips the connection reports.

No row on this page is a measured time. A figure here would have to be copied from a real run, and this page does not invent one.

## Where the CI numbers are

`.github/workflows/batch-proof.yml` runs on a pull request, on a push to main, and when someone starts it with `workflow_dispatch`. One Ubuntu job starts Redis 7 and SQL Server 2022, then runs:

```
dotnet run --project benchmarks/Rechunk.RealData -c Release -f net10.0 -- --batch-proof --out artifacts/batch-proof
```

The job uploads `batch-proof.md` and `batch-proof.json`. Those two files are the published CI numbers: runner specs, median and p95, round trips, invariant checks, the limits above, the dataset pin, and the attribution line.

A four-store run was not executed in the environment that added this page, because Redis and SQL Server were not started there. This page therefore does not list median, p95 or round-trip figures. The first green run of that workflow is what fills them in, as artifacts, not as rows copied into git.

`--batch-proof --smoke` uses the same pinned sample, a short slice, and InMemory and SQLite only. That command was run on the machine that prepared this page (Ubuntu 24.04.5 LTS, 4 processors, 15.6 GiB, .NET 10.0.16) and it exited 0. Redis and SQL Server were not part of that run. Its timings are a smoke check, not the four-store CI result, so they are not listed here.

## Reproduce

From the repo root. Redis and SQL Server are optional. A missing variable skips that store, and the summary says not run.

```
export RECHUNK_REDIS=localhost:6379
export RECHUNK_SQLSERVER='Server=127.0.0.1,1433;User ID=sa;Password=Rechunk_test_123;TrustServerCertificate=True;Encrypt=True'

dotnet run --project benchmarks/Rechunk.RealData -c Release -f net10.0 -- --batch-proof --out /tmp/rechunk-batch-proof
```

`--smoke` uses a short slice and batch sizes 1 and 8, on InMemory and SQLite only.

## Source and license

The sample comes from the [dotnet/docs](https://github.com/dotnet/docs) repository, published by Microsoft under the Creative Commons Attribution 4.0 International license (CC-BY-4.0). The license text for this pin is [the LICENSE file at the pinned commit](https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE). No files from the corpus are committed here.
