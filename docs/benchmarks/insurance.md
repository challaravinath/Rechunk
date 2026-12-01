# P&C insurance: GNOTHEIA synthetic claims

One .NET 10 run on the GNOTHEIA synthetic insurance dataset, version 2. The parquet file is not in this repo. I used every claim.

## Data

| | |
| --- | --- |
| page | https://huggingface.co/datasets/gratex/GNOTHEIA-synthetic-insurance-dataset-v2 |
| file | https://huggingface.co/datasets/gratex/GNOTHEIA-synthetic-insurance-dataset-v2/resolve/main/data.parquet |
| sha256 | `d9f14419b47923656c8a5d10e37e49977bd28d4b903f638c8ea7f2e732db7cfb` |
| license | Apache-2.0 |
| claims | 2305 |
| claimants | 100 |
| documents | 25341 |
| empty documents | 0 |
| document types | 11 |

The file is one polycontext per row. I took `claim.claimant`, `claim.claimId`, and each `contextDocuments` entry (`documentType` and `extractedDocumentContent`). Claimant names look like `SYN-Given-16 SYN-Family-94`. The publisher says the set is synthetic and was not built from real customer records. This run checks dedup and erasure. It does not check whether a detector can find a realistic name.

Document counts:

| type | documents |
| --- | --- |
| photo_evidence | 11763 |
| damage_calculation | 2305 |
| first_notice_of_loss | 2305 |
| site_inspection | 2305 |
| online_form_submission | 1828 |
| invoice | 1313 |
| deposit_invoice | 1075 |
| certificate_of_ownership | 888 |
| nhmi_report | 810 |
| police_confirmation | 443 |
| fire_brigade_report | 306 |

The pipeline is the default near duplicate setup. The embedder is a counter. The store for erasure is SQLite in the temp folder, with a scope key. Receipt bytes change from run to run because the scope key is random. The counts are from this run.

## Machine

| | |
| --- | --- |
| OS | Ubuntu 24.04.5 LTS |
| CPU | 4 vCPU, Intel Xeon, family 6 model 207 |
| RAM | 15 GiB |
| SDK | .NET SDK 10.0.404 |
| runtime | .NET 10.0.15 |
| store | SQLite, Microsoft.Data.Sqlite 8.0.33 |

## Before Rechunk and after, dedup

The dedup table is the 25341 document texts, in claim order and then document type. Before Rechunk, every document is embedded. After Rechunk, only new text is.

| | chunks | sent to the embedder | exact | simhash | minhash | saved | ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before Rechunk | 25341 | 25341 | 0 | 0 | 0 | 0 | |
| After Rechunk | 25341 | 25339 | 2 | 0 | 0 | 2 | 4793 |

Saved is 2 of 25341, which prints as 0.0% at one decimal. These synthetic documents do not repeat each other often enough for SimHash or MinHash to skip any. The built-in detector flagged 7 of the 25341 chunks. I am not treating that as name detection. The names are placeholders.

The erase ingest adds one short claim summary chunk per claim, so the stored corpus is 2305 + 25341 = 27646 chunks. That pass sent 27644 chunks, embedded 27644, and skipped 2, in 47526 ms. The 2 skips are the same two exact document copies.

## Erase by claimant

Each chunk is linked to the subject `claimant` plus the claimant string. I erased all 100 claimants.

| | |
| --- | --- |
| claimants | 100 |
| chunks removed | 27644 |
| receipts that verified | 100 |
| leftover chunks | 0 |
| erase total | 74507.62 ms |
| erase min, median, max | 130.04 ms, 793.07 ms, 1413.23 ms |

`VerifyErasureReceiptAsync` returned true for every receipt. The signature is HMAC-SHA256 under the scope key. I set one signature to zeros and verification returned false.

After each erase, that claimant's access report had 0 chunks. The sum of chunks removed is 27644, which is every chunk the ingest stored. A receipt does not delete vectors in the caller's store. It lists the ids so the caller can.

## What this does not show

It does not show that Rechunk would find a real person's name in a claim file. The names are synthetic tokens. It does not show a useful near duplicate rate on this set, because the documents are almost all distinct. It does not score a claim decision. Erase times are one SQLite file on this machine.

## Reproduce

```
dotnet run -c Release -f net10.0 --project benchmarks/Rechunk.RealData -- --insurance
```

The runner downloads the parquet into the temp folder and checks the SHA-256. Do not commit the file.

## Source and license

GNOTHEIA Synthetic Insurance Dataset v2 is published by Gratex International at the page above under the Apache-2.0 license. No rows from it are committed here.
