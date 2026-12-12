# Batch write path

One proof compares single calls with the batch write path on the same chunks. InMemory and SQLite always run. Redis runs when `RECHUNK_REDIS` is set. SQL Server runs when `RECHUNK_SQLSERVER` is set. The GitHub Actions workflow runs all four in one job.

The proof does not score answer quality. The clock starts after the fingerprints are computed, so an embedder is not in the time.

The index of the public proofs is [evidence.md](../evidence.md).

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

These times are from one process on the machine that ran the proof. A CI runner is noisy, and a container started for the run is not tuned. The embedder is not in the clock. Fingerprints are computed before the clock starts. Each batch size uses a fresh store. The single path calls `ClaimAsync` and `CommitAsync` one chunk at a time, and looks up bands one fingerprint at a time. The batch path calls `LookupBandsBatchAsync`, `ClaimBatchAsync` and `CommitBatchAsync` for each group. `CommitBatchAsync` still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have changed, so that commit does not collapse to one round trip. The claim batch and the band lookup are the calls that do.

In memory has no statement counter. Its round trips are the claim calls and the commit calls, and a batch runs those one after another. SQLite round trips are statements from `SqliteCommandCounter`, and the transaction count is listed beside them. Redis round trips are the scripts and commands `RedisRoundTrips` counts. SQL Server round trips are the server round trips the connection reports.

## Verified CI run

The lines below are copied from the `batch-proof.md` artifact of GitHub Actions run [48790710936](https://github.com/challaravinath/Rechunk/actions/runs/48790710936), commit `f2b4259`, on 2026-12-11. Each pair is single call, then batch. I did not round a figure.

### Environment

| | |
| --- | --- |
| OS | Ubuntu 26.04.1 LTS |
| CPU | AMD EPYC 9V45 96-Core Processor |
| memory | 15.6 GiB |
| .NET | .NET 10.0.16 |
| processors | 4 |
| runner | GitHub Actions 1000000842, Linux, X64, run 48790710936 |
| SQLite client | Microsoft.Data.Sqlite 8.0.33 |
| SQLite engine | 3.53.3 |
| Redis client | StackExchange.Redis 2.13.23 |
| SQL client | Microsoft.Data.SqlClient 5.2.2 |

The dataset on that run is the pin in [Data](#data): 40 files, 800 chunks, 40 sample files, chunk limit 800, seed 2026.

### InMemory (server: none)

- batch size 1: single vs batch -> chunks 800/800, claimed 731/731, committed 731/731, skipped 69/69 (claim already committed 69/69, commit already committed 0/0), round trips 1531/1531 (claim 800/800, commit 731/731), median ms/chunk 0.0038/0.0057, p95 ms/chunk 0.0176/0.0195, median ms/batch 0.0038/0.0057, p95 ms/batch 0.0176/0.0195
- batch size 32: single vs batch -> chunks 800/800, claimed 731/746, committed 731/731, skipped 69/69 (claim already committed 69/54, commit already committed 0/15), round trips 1531/1546 (claim 800/800, commit 731/746), median ms/chunk 0.0058/0.0051, p95 ms/chunk 0.0091/0.0069, median ms/batch 0.1855/0.1617, p95 ms/batch 0.2897/0.2218
- batch size 256: single vs batch -> chunks 800/800, claimed 731/763, committed 731/731, skipped 69/69 (claim already committed 69/37, commit already committed 0/32), round trips 1531/1563 (claim 800/800, commit 731/763), median ms/chunk 0.0053/0.0051, p95 ms/chunk 0.0055/0.0054, median ms/batch 1.2102/1.1460, p95 ms/batch 1.4059/1.3766
- All invariant checks pass (identical committed rows 731/731 mismatch 0, no committed chunk without a claim, leftover claims 0, WritePathInvariant seeds 1, 2, 3 and retries all pass: near committed 1, owner mismatch 0, missing 0, expired claims 0).

### SQLite (server: 3.53.3)

- batch size 1: single vs batch -> chunks 800/800, claimed 731/731, committed 731/731, skipped 69/69 (claim already committed 69/69, commit already committed 0/0), round trips 19210/20013 (claim 8191/8994, commit 11019/11019), claim transactions 800/800, commit transactions 731/731, median ms/chunk 0.4969/0.5043, p95 ms/chunk 1.1509/2.5583, median ms/batch 0.4969/0.5043, p95 ms/batch 1.1509/2.5583
- batch size 32: single vs batch -> chunks 800/800, claimed 731/746, committed 731/731, skipped 69/69 (claim already committed 69/54, commit already committed 0/15), round trips 19210/16158 (claim 8191/5049, commit 11019/11109), claim transactions 800/25, commit transactions 731/746, median ms/chunk 0.5099/0.4683, p95 ms/chunk 0.6424/0.6337, median ms/batch 16.3152/14.9864, p95 ms/batch 20.5582/20.2777
- batch size 256: single vs batch -> chunks 800/800, claimed 731/763, committed 731/731, skipped 69/69 (claim already committed 69/37, commit already committed 0/32), round trips 19210/16016 (claim 8191/4824, commit 11019/11192), claim transactions 800/4, commit transactions 731/763, median ms/chunk 0.4946/0.4018, p95 ms/chunk 0.5035/0.5008, median ms/batch 124.5340/91.3269, p95 ms/batch 128.9057/128.2040
- All invariant checks pass (identical committed rows 731/731 mismatch 0, no committed chunk without a claim, leftover claims 0, WritePathInvariant seeds 1, 2, 3 and retries all pass).

### Redis (server: 7.4.12)

- batch size 1: single vs batch -> chunks 800/800, claimed 731/731, committed 731/731, skipped 69/69 (claim already committed 69/69, commit already committed 0/0), round trips 2804/2804 (claim 1340/1340, commit 1464/1464), median ms/chunk 0.3989/0.3849, p95 ms/chunk 1.1336/1.1324, median ms/batch 0.3989/0.3849, p95 ms/batch 1.1336/1.1324
- batch size 32: single vs batch -> chunks 800/800, claimed 731/746, committed 731/731, skipped 69/69 (claim already committed 69/54, commit already committed 0/15), round trips 2804/1575 (claim 1340/85, commit 1464/1490), median ms/chunk 0.5665/0.3693, p95 ms/chunk 0.8241/0.4932, median ms/batch 18.1270/11.8190, p95 ms/batch 26.3716/15.7825
- batch size 256: single vs batch -> chunks 800/800, claimed 731/763, committed 731/731, skipped 69/69 (claim already committed 69/37, commit already committed 0/32), round trips 2804/1578 (claim 1340/56, commit 1464/1522), median ms/chunk 0.5331/0.3400, p95 ms/chunk 0.5944/0.3525, median ms/batch 121.1935/81.6055, p95 ms/batch 152.1655/90.2424
- All invariant checks pass (identical committed rows 731/731 mismatch 0, no committed chunk without a claim, leftover claims 0, WritePathInvariant seeds 1, 2, 3 and retries all pass).

### SQL Server (server: 16.0.4335.5)

- batch size 1: single vs batch -> chunks 800/800, claimed 731/731, committed 731/731, skipped 69/69 (claim already committed 69/69, commit already committed 0/0), round trips 9229/8428 (claim 4464/3663, commit 4765/4765), median ms/chunk 3.3290/6.3481, p95 ms/chunk 24.9785/29.2401, median ms/batch 3.3290/6.3481, p95 ms/batch 24.9785/29.2401
- batch size 32: single vs batch -> chunks 800/800, claimed 731/746, committed 731/731, skipped 69/69 (claim already committed 69/54, commit already committed 0/15), round trips 9229/4970 (claim 4464/150, commit 4765/4820), median ms/chunk 7.1113/5.1456, p95 ms/chunk 10.9298/9.9524, median ms/batch 227.5627/164.6581, p95 ms/batch 349.7547/318.4774
- batch size 256: single vs batch -> chunks 800/800, claimed 731/763, committed 731/731, skipped 69/69 (claim already committed 69/37, commit already committed 0/32), round trips 9229/4987 (claim 4464/111, commit 4765/4876), median ms/chunk 7.2826/6.0987, p95 ms/chunk 9.1592/7.3927, median ms/batch 1636.4109/1288.3204, p95 ms/batch 2344.7620/1892.5342
- All invariant checks pass (identical committed rows 731/731 mismatch 0, no committed chunk without a claim, leftover claims 0, WritePathInvariant seeds 1, 2, 3 and retries all pass).
- Overall result: pass.

## Where the CI numbers are

`.github/workflows/batch-proof.yml` runs on a pull request, on a push to main, and when someone starts it with `workflow_dispatch`. One Ubuntu job starts Redis 7 and SQL Server 2022, then runs:

```
dotnet run --project benchmarks/Rechunk.RealData -c Release -f net10.0 -- --batch-proof --out artifacts/batch-proof
```

The job uploads `batch-proof.md` and `batch-proof.json`. It also prints `artifacts/batch-proof/batch-proof.md` in the job log and appends that file to the run summary, so a later run can be read there without downloading the artifact. [Verified CI run](#verified-ci-run) is run 48790710936. I read those figures from the uploaded artifact. A later run writes a new artifact. It does not edit this page.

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
