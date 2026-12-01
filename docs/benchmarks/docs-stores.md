# Docs on three stores, and a second commit

One .NET 10 run of the public data harness on markdown from [dotnet/docs](https://github.com/dotnet/docs). The clone is not in this repo. The older single-machine sample is still in [dotnet-docs.md](dotnet-docs.md). This page is a smaller fixed sample, so the skip rate here is not the 21.6% figure.

## Data

| | |
| --- | --- |
| repo | https://github.com/dotnet/docs |
| older commit | `82937f4b2a89a5a160719ada30fe4cdab947907a` (2026-11-06) |
| newer commit | `febe6ad2a1714b142254e70ba47ef145a7160524` (2026-11-30) |
| files in both trees | 13527 markdown files under `docs/` |
| sample | 400 of those paths, seed 2026, the same shuffle as `benchmarks/Rechunk.RealData` |

The harness lists the paths that exist in both checkouts, shuffles them with seed 2026, keeps 400, then sorts those paths so the order is stable. The splitter is the one in [dotnet-docs.md](dotnet-docs.md). Includes are not expanded. The pipeline is the normal one: exact hash, SimHash distance 3, MinHash 0.85, MinHash confirms a SimHash hit, and the three guards are on. Language detection is off.

The embedder is a counter. It returns a zero vector and does not call a model. A "before" time is only the time to hand the text to that counter.

## Machine

| | |
| --- | --- |
| OS | Ubuntu 24.04.5 LTS |
| CPU | 4 vCPU, Intel Xeon, family 6 model 207 |
| RAM | 15 GiB |
| SDK | .NET SDK 10.0.404 |
| runtime | .NET 10.0.15 |
| SQLite | Microsoft.Data.Sqlite 8.0.33, a file in the temp folder |
| Redis | 7.0.15, localhost:6379 |
| SQL Server | 2025 CU11, 17.0.5065.9, developer edition, localhost:1433 |

## Before Rechunk and after, one commit

The chunks are the 400 files at the older commit. Before Rechunk, every chunk is sent to the embedder. After Rechunk, a duplicate is not.

| | chunks | sent to the embedder | exact | simhash | minhash | saved | saved % |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before Rechunk | 8026 | 8026 | 0 | 0 | 0 | 0 | 0% |
| After, in memory | 8026 | 6543 | 1478 | 1 | 4 | 1483 | 18.5% |
| After, SQLite | 8026 | 6543 | 1478 | 1 | 4 | 1483 | 18.5% |
| After, Redis | 8026 | 6543 | 1478 | 1 | 4 | 1483 | 18.5% |
| After, SQL Server | 8026 | 6543 | 1478 | 1 | 4 | 1483 | 18.5% |

The three stores agreed with the in memory pass on every count. 1478 of the 1483 skips are exact repeats.

| store | ms | chunks/s |
| --- | --- | --- |
| in memory | 470 | 17077 |
| SQLite | 3766 | 2131 |
| Redis | 2799 | 2867 |
| SQL Server | 54250 | 148 |

The in memory time is `DeduplicateAsync` only. The store times include committing each new chunk, which is the write the next batch has to see. SQL Server did that one row at a time on this machine, which is why it is the slow row. The counter itself, with no dedup, finished the 8026 chunks in 1 ms. That number is not a model.

## Before Rechunk and after, the second commit

Same 400 paths, now at the newer commit. That tree also had 8026 chunks. I ran the second ingest on SQLite.

Before Rechunk, the new text is embedded from scratch. Nothing is kept because the text is already in the store, and nothing returns the ids of vectors that the new text no longer uses.

After Rechunk, the first revision is the older commit (6543 chunks sent, which matches the row above). The second revision is the newer commit.

| | chunks in the new commit | sent to the embedder | unchanged chunks skipped | dedup skips on new text | orphan chunk ids |
| --- | --- | --- | --- | --- | --- |
| Before Rechunk | 8026 | 8026 | 0 | 0 | 0 |
| After Rechunk | 8026 | 9 | 8017 | 0 | 9 |

8017 + 9 = 8026. The second pass took 314 ms. The nine ids are the ones `DeleteAsync` received, in order:

```
28e9cf614ec7df9461d74783815beff9b63d89361df814f4d3d9b8245b8eb647
4b7c7546d30c7e488d853e8863aec6f7355116ede9f76b5552c19cb0e8367c6f
912f83cc2444e8b6be2c57bd72b57b1e55c1e8ac10f07a267af0dc5db75391b9
9e7a1dfbac97ec471053ed036d0f267ff63bf3cda9368a13183996cfb7715970
b90895439af396aa81aaf1bc6c3424fe7371b1cecf1f092c8f8025ee157676a7
c7ee2e2a38e9169cd477d4dc82674963f010fd0c0200de870a46cf7b046ed59e
cdb0ba4154213138a2bca6103a261c3401d647e3673dcf4220c4ad4da08e88e0
ddac8d0f7284749e417ca2150103113caffceeab5b6ee571f89d8f5c87de3988
e8898c1cb0116c5d6e204467a4dee03cd6f54a25fd8804e9ed26a15bf4ff94ac
```

SHA-256 of that list, one id per line and no trailing newline after the last id, is `4d55aeca449321ac41e26a1cfc9c08a27a7d50cc52446369d1f59a65604109c9`.

## What this does not show

No row scores answer quality. The files are English markdown from one repo, and 400 files is not the 2500 file sample. The store times are one process on one machine. SQL Server was a local developer instance, not Azure SQL.

## Reproduce

From the repo root, with Redis on `localhost:6379` and SQL Server reachable. The runner clones the two commits into the temp folder. It does not write the files into the repo.

```
export RECHUNK_REDIS=localhost:6379
export RECHUNK_SQLSERVER='Server=127.0.0.1,1433;User ID=sa;Password=Rechunk_test_123;TrustServerCertificate=True;Encrypt=True;Connect Timeout=15'

dotnet run -c Release -f net10.0 --project benchmarks/Rechunk.RealData -- --docs
```

If Redis or SQL Server is down, that row is skipped and the command says so. SQLite always runs.

## Source and license

The sample comes from the [dotnet/docs](https://github.com/dotnet/docs) repo, published by Microsoft under the Creative Commons Attribution 4.0 license. No files from it are committed here.
