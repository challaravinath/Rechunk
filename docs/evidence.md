# Evidence

This page is the index of what Rechunk checks on public data and in CI. Counts and timings only. No chunk text is copied here.

## What CI proves

[Batch write path](benchmarks/batch-proof.md) is the four-store run. GitHub Actions run [48790710936](https://github.com/challaravinath/Rechunk/actions/runs/48790710936), commit `f2b4259`, on 2026-12-11, passed on InMemory, SQLite 3.53.3, Redis 7.4.12, and SQL Server 16.0.4335.5. The sample is 40 files and 800 chunks from dotnet/docs, seed 2026. Each store ran batch sizes 1, 32, and 256. Single call and batch both committed 731 rows, with 0 mismatches, no committed chunk without a claim, and 0 leftover claims. `WritePathInvariant` seeds 1, 2, and 3, and the retries, passed on every store. Every store reports the same race detail: near committed 1, owner mismatch 0, missing 0, expired claims 0.

The same workflow file, `.github/workflows/batch-proof.yml`, is what produced that artifact. I read the figures from the uploaded `batch-proof.md`, not from a second local timing. `.github/workflows/ci.yml` is a different check. Its build job runs the test suite on Ubuntu and Windows with no store variables set. Its Redis job and its SQL Server job run that suite again with `RECHUNK_REDIS` or `RECHUNK_SQLSERVER` set. Those jobs are the contract tests. They are not the timed batch proof.

| | |
| --- | --- |
| OS | Ubuntu 26.04.1 LTS |
| CPU | AMD EPYC 9V45 96-Core Processor |
| memory | 15.6 GiB |
| .NET | .NET 10.0.16 |
| processors | 4 |
| runner | GitHub Actions 1000000842, Linux, X64, run 48790710936 |
| SQLite | Microsoft.Data.Sqlite 8.0.33, engine 3.53.3 |
| Redis client | StackExchange.Redis 2.13.23, server 7.4.12 |
| SQL client | Microsoft.Data.SqlClient 5.2.2, server 16.0.4335.5 |

Claimed rows are not the same number as committed rows once the batch is larger than one. On every store the artifact records claimed 731/731 at batch size 1, 731/746 at 32, and 731/763 at 256. Committed stays 731/731. Skipped stays 69/69. The batch pass claims some near duplicates and then drops them at commit, which is why claim already committed and commit already committed trade off. The full lines, including per-batch milliseconds, are in [batch-proof.md](benchmarks/batch-proof.md).

## What it does not claim

The run does not score answer quality. It does not time an embedder. Fingerprints are computed before the clock starts. It is one process on a GitHub-hosted runner, and the Redis and SQL Server containers are started for the job and left at their image defaults. A faster median on that runner is not a capacity plan.

`CommitBatchAsync` still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have changed. The commit does not collapse to one round trip. The claim batch and the band lookup are the calls that do. In memory has no statement counter. Its round trips are the claim calls and the commit calls.

The other pages under `docs/benchmarks/` are one-machine runs. They are not rows from run 48790710936.

## Four-store summary

Each cell is the single-call pass, then the batch pass. Commit is 731/731 on every row. Claim transactions are listed only where the artifact lists them, which is SQLite. Median and p95 are milliseconds per chunk.

A round trip is not the same counter on every store. InMemory counts claim calls and commit calls, and a batch runs those one after another, so its trip count does not drop when the batch grows. SQLite counts statements from `SqliteCommandCounter`, and the transaction count sits beside them: claim transactions fall from 800 to 25 at batch size 32, and to 4 at batch size 256. Redis counts scripts and commands. SQL Server counts the server round trips the connection reports. On SQLite, Redis, and SQL Server the claim round trips are what fall as the batch grows. Commit round trips do not, because the near-duplicate check inside `CommitBatchAsync` is still one chunk at a time.

Each batch size uses a fresh store. The 69 skips on the single path are claims of a hash that is already committed. At batch sizes 32 and 256 some of those show up as commit already committed instead. The two paths still commit the same 731 rows.

| store | server | size | round trips | claim round trips | claim transactions | median ms/chunk | p95 ms/chunk |
| --- | --- | --- | --- | --- | --- | --- | --- |
| InMemory | none | 1 | 1531/1531 | 800/800 | | 0.0038/0.0057 | 0.0176/0.0195 |
| InMemory | none | 32 | 1531/1546 | 800/800 | | 0.0058/0.0051 | 0.0091/0.0069 |
| InMemory | none | 256 | 1531/1563 | 800/800 | | 0.0053/0.0051 | 0.0055/0.0054 |
| SQLite | 3.53.3 | 1 | 19210/20013 | 8191/8994 | 800/800 | 0.4969/0.5043 | 1.1509/2.5583 |
| SQLite | 3.53.3 | 32 | 19210/16158 | 8191/5049 | 800/25 | 0.5099/0.4683 | 0.6424/0.6337 |
| SQLite | 3.53.3 | 256 | 19210/16016 | 8191/4824 | 800/4 | 0.4946/0.4018 | 0.5035/0.5008 |
| Redis | 7.4.12 | 1 | 2804/2804 | 1340/1340 | | 0.3989/0.3849 | 1.1336/1.1324 |
| Redis | 7.4.12 | 32 | 2804/1575 | 1340/85 | | 0.5665/0.3693 | 0.8241/0.4932 |
| Redis | 7.4.12 | 256 | 2804/1578 | 1340/56 | | 0.5331/0.3400 | 0.5944/0.3525 |
| SQL Server | 16.0.4335.5 | 1 | 9229/8428 | 4464/3663 | | 3.3290/6.3481 | 24.9785/29.2401 |
| SQL Server | 16.0.4335.5 | 32 | 9229/4970 | 4464/150 | | 7.1113/5.1456 | 10.9298/9.9524 |
| SQL Server | 16.0.4335.5 | 256 | 9229/4987 | 4464/111 | | 7.2826/6.0987 | 9.1592/7.3927 |

SQLite commit transactions on that run are 731/731, 731/746, and 731/763 at batch sizes 1, 32, and 256.

## Other measured runs

These files are in the repo. Each one names its machine, its sample, and its license or terms. None of them is the four-store CI artifact.

| page | what it records |
| --- | --- |
| [dotnet-docs.md](benchmarks/dotnet-docs.md) | Dedup sweep on 2500 of 13555 markdown files at the older pin. 54085 chunks, 11675 embeds skipped (11610 exact, 21 SimHash, 44 MinHash) with the guards on. One machine, .NET 8. |
| [docs-stores.md](benchmarks/docs-stores.md) | 400 shared paths at both pins. At the older pin, 8026 chunks, 1483 skipped, and the same counts on memory, SQLite, Redis, and SQL Server. At the newer pin, on SQLite, 9 chunks sent and 8017 unchanged. One machine, .NET 10. |
| [finance.md](benchmarks/finance.md) | Built-in PII rules on 26019 English documents and 118965 labeled spans. 6528 spans overlapped a finding. 5687 documents changed under a mask policy. |
| [healthcare.md](benchmarks/healthcare.md) | 400 Synthea patients, 20752 chunks, 0 dedup skips. Erasure removed 20752 chunks, 400 receipts verified, 0 leftover. |
| [insurance.md](benchmarks/insurance.md) | 2305 claims, 25341 documents, 2 exact skips. Erasure of 100 claimants removed 27644 chunks, 100 receipts verified, 0 leftover. |
| [paws.md](benchmarks/paws.md) | 8000 labeled pairs. Defaults merged 41: 34 labeled paraphrases and 7 not. Precision 34/41, recall 34/3536. |
| [synthetic.md](benchmarks/synthetic.md) | Planted edits on text the harness generates. 4000 base chunks plus 1500 variants. Not a downloaded dataset. |

Those pages say what they leave out. The docs sweep is one English corpus and a hand check of 20 near pairs, not a score of every pair. The finance page says the rules miss names, companies, and streets, and that 5164 of 7737 email findings were not on a labeled span. The healthcare page says the built-in rules found no name, street, or SSN on that slice. The insurance page says the names are synthetic tokens. The PAWS recall is low because those paraphrases are rewordings, not near copies. None of these pages scores answer quality.

## Datasets and licenses

Every set below is public. The harness downloads or clones it into a temp folder and does not commit the files. The pin is a git commit where the set is a git repo, and a sha256 where the harness checks a file. A dataset repo commit is the Hugging Face repo revision used to read the license, and the sha256 is what the harness checks.

| dataset | source | pin | license | license URL |
| --- | --- | --- | --- | --- |
| dotnet/docs | https://github.com/dotnet/docs.git | `82937f4b2a89a5a160719ada30fe4cdab947907a` (2026-11-06) | CC-BY-4.0 | https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE |
| dotnet/docs, newer tree | https://github.com/dotnet/docs.git | `febe6ad2a1714b142254e70ba47ef145a7160524` (2026-11-30) | CC-BY-4.0 | https://github.com/dotnet/docs/blob/febe6ad2a1714b142254e70ba47ef145a7160524/LICENSE |
| Gretel synthetic PII finance, English | https://huggingface.co/datasets/gretelai/synthetic_pii_finance_multilingual | repo `7b844d16738527a04264f50214cb426a4cea0897`. File sha256 `2858af81ec59d8528f81059facb099ac33e6b47caf2501da3eac113bccfee9c7` | Apache-2.0 | https://www.apache.org/licenses/LICENSE-2.0 |
| Synthea 10k COVID CSV | https://synthetichealth.github.io/downloads.html | sha256 `559757dc849f4361a328f456d2c0a20c6df72419068321c753c6be787161e937` of https://synthetichealth.github.io/synthea-sample-data/downloads/10k_synthea_covid19_csv.zip | unrestricted use, as stated on the downloads page. The benchmark also points at https://synthea.mitre.org/terms | https://synthetichealth.github.io/downloads.html |
| GNOTHEIA synthetic insurance v2 | https://huggingface.co/datasets/gratex/GNOTHEIA-synthetic-insurance-dataset-v2 | repo `deaf8028cf6de823d8edbe229202a625d58bd793`. File sha256 `d9f14419b47923656c8a5d10e37e49977bd28d4b903f638c8ea7f2e732db7cfb` | Apache-2.0 | https://www.apache.org/licenses/LICENSE-2.0 |
| PAWS wiki labeled final, test | https://github.com/google-research-datasets/paws | Hugging Face `google-research-datasets/paws`, config `labeled_final`, split `test`, revision `161ece9501cf0a11f3e48bd356eaa82de46d6a09`. Parquet sha256 `ae342ff12bb84b84b95f468abf5db6cb7c7bd578271299fe9c99be75b8132f4d` | other. The pinned card says the set may be freely used for any purpose, and that credit to Google LLC is appreciated | https://huggingface.co/datasets/google-research-datasets/paws/blob/161ece9501cf0a11f3e48bd356eaa82de46d6a09/README.md |

Attribution:

- dotnet/docs by Microsoft, pins `82937f4b2a89a5a160719ada30fe4cdab947907a` and `febe6ad2a1714b142254e70ba47ef145a7160524`, used under CC-BY-4.0. License texts: https://github.com/dotnet/docs/blob/82937f4b2a89a5a160719ada30fe4cdab947907a/LICENSE and https://github.com/dotnet/docs/blob/febe6ad2a1714b142254e70ba47ef145a7160524/LICENSE.
- Gretel synthetic PII finance by Alex Watson, Yev Meyer, Maarten Van Segbroeck, Matthew Grossman, Sami Torbey, Piotr Mlocek, and Johnny Greco, 2024, https://huggingface.co/datasets/gretelai/synthetic_pii_finance_multilingual, Apache-2.0.
- Synthea 10k COVID CSV by the MITRE Corporation. Cite Walonoski, Kramer, Nichols, Quina, Moesel, Hall, Duffett, Dube, Gallagher, and McLachlan, JAMIA 2018, https://doi.org/10.1093/jamia/ocx079. For the COVID sample, cite Walonoski, Klaus, Granger, Hall, Gregorowicz, Neyarapally, Watson, and Eastman, Intelligence-Based Medicine 2020, https://doi.org/10.1016/j.ibmed.2020.100007.
- GNOTHEIA Synthetic Insurance Dataset v2 by Gratex International a.s., Apache-2.0, https://huggingface.co/datasets/gratex/GNOTHEIA-synthetic-insurance-dataset-v2.
- PAWS by Google LLC. Zhang, Baldridge, and He, PAWS: Paraphrase Adversaries from Word Scrambling, NAACL 2019. https://github.com/google-research-datasets/paws

[synthetic.md](benchmarks/synthetic.md) does not use an external corpus.

## Invariants and CI

The prose for these behaviors is [how it works](how-it-works.md), [erasure](erasure.md), [PII](pii.md), and [audit](audit.md). The checks are the tests. `ci.yml` runs them. `batch-proof.yml` is the timed four-store proof, not a substitute for the contract tests.

| claim | tests | workflow |
| --- | --- | --- |
| A hash is claimed by one holder, and a commit without that claim does nothing | [FingerprintStoreContract.cs](../tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs) (`A_new_hash_is_claimed`, `Committing_without_a_claim_or_with_the_wrong_holder_does_nothing`, `Many_parallel_claimers_of_one_hash_give_exactly_one_winner`), wired for memory, SQLite, and Redis in [FingerprintStoreContractTests.cs](../tests/Rechunk.Core.Tests/Store/FingerprintStoreContractTests.cs) and for SQL Server in [SqlServerStoreTests.cs](../tests/Rechunk.Core.Tests/Store/SqlServerStoreTests.cs) | [ci.yml](../.github/workflows/ci.yml) |
| A batch matches the same calls made one at a time | [BatchWriteContract.cs](../tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs), [BatchWriteContractTests.cs](../tests/Rechunk.Core.Tests/Store/BatchWriteContractTests.cs), [SqliteNativeBatchTests.cs](../tests/Rechunk.Core.Tests/Store/SqliteNativeBatchTests.cs), [RedisNativeBatchTests.cs](../tests/Rechunk.Core.Tests/Store/RedisNativeBatchTests.cs), [SqlServerNativeBatchTests.cs](../tests/Rechunk.Core.Tests/Store/SqlServerNativeBatchTests.cs) | [ci.yml](../.github/workflows/ci.yml), and the row check in [batch-proof.yml](../.github/workflows/batch-proof.yml) |
| An expired claim can be listed and removed, and a crash before commit is cleared by the sweep | `An_expired_pending_claim_can_be_listed_and_removed_and_a_live_or_committed_one_cannot` and `A_crash_after_the_vector_write_and_before_commit_is_cleared_by_the_expired_claim_sweep` in [FingerprintStoreContract.cs](../tests/Rechunk.Core.Tests/Store/FingerprintStoreContract.cs). `A_claim_batch_that_fails_partway_leaves_claims_the_sweep_can_clear_and_a_retry_finishes` in [BatchWriteContract.cs](../tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs) | [ci.yml](../.github/workflows/ci.yml). The batch proof also requires leftover claims 0 |
| Erasure and the subject index | [EraseSubjectTests.cs](../tests/Rechunk.Core.Tests/EraseSubjectTests.cs), [SubjectIndexTests.cs](../tests/Rechunk.Core.Tests/SubjectIndexTests.cs), [ErasurePlanContract.cs](../tests/Rechunk.Core.Tests/Store/ErasurePlanContract.cs) | [ci.yml](../.github/workflows/ci.yml) |
| PII gate: flag, mask, and block run before the fingerprint | [PiiPolicyTests.cs](../tests/Rechunk.Core.Tests/Pii/PiiPolicyTests.cs), [PiiDetectorTests.cs](../tests/Rechunk.Core.Tests/Pii/PiiDetectorTests.cs) | [ci.yml](../.github/workflows/ci.yml) |
| Audit log stores the event and not the chunk text | [AuditLogContract.cs](../tests/Rechunk.Core.Tests/Audit/AuditLogContract.cs), [AuditLogContractTests.cs](../tests/Rechunk.Core.Tests/Audit/AuditLogContractTests.cs), [AuditWriterTests.cs](../tests/Rechunk.Core.Tests/Audit/AuditWriterTests.cs) | [ci.yml](../.github/workflows/ci.yml) |
| Batch and single-call workers leave one committed row per hash | `Batch_and_single_call_workers_racing_leave_one_committed_chunk_per_hash` in [BatchWriteContract.cs](../tests/Rechunk.Core.Tests/Store/BatchWriteContract.cs), and `WritePathInvariant` in [BatchProof.Checks.cs](../benchmarks/Rechunk.RealData/BatchProof.Checks.cs) | [ci.yml](../.github/workflows/ci.yml) for the contract, [batch-proof.yml](../.github/workflows/batch-proof.yml) for seeds 1, 2, and 3 |

## Limits

The times are from one process on the runner that executed the proof. They are not a measure of several workers.

That runner is shared. Another job on the same machine can move a median. I copied one run. I did not average repeats.

Redis 7 and SQL Server 2022 are the containers the workflow starts from the published images. The job does not tune memory, durability, or the connection pool.

The clock starts after the fingerprints exist. An embedder is not in the milliseconds.

`CommitBatchAsync` checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have changed. A larger batch cuts claim round trips. It does not cut that commit to one round trip.

The artifact and these pages publish counts and metrics. Chunk text is not written out. The longer wording of the same limits is in [batch-proof.md](benchmarks/batch-proof.md).
