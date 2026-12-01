# Healthcare: Synthea 10k COVID CSV

One .NET 10 run on the Synthea 10k COVID CSV zip. The zip is not in this repo. I kept the first 400 patients when their ids are sorted as strings, and I built one document per patient.

## Data

| | |
| --- | --- |
| page | https://synthetichealth.github.io/downloads.html |
| zip | https://synthetichealth.github.io/synthea-sample-data/downloads/10k_synthea_covid19_csv.zip |
| sha256 | `559757dc849f4361a328f456d2c0a20c6df72419068321c753c6be787161e937` |
| terms | https://synthea.mitre.org/terms |
| slice | first 400 patients by id, ordinal sort |
| patients used | 400 |
| encounter rows | 10176 |
| condition rows | 3853 |
| chunks | 20752 |

Synthea is synthetic data from MITRE. It is not real patient data and it is not PHI. This zip has `patients.csv`, `encounters.csv`, and `conditions.csv`. It does not have `claims.csv`. The claim text is the base cost, the total claim cost, and the payer coverage on the encounter row.

Each patient document is:

- one demographics chunk (name, birth date, sex, race, ethnicity, address, SSN, drivers license, passport, when the column is not empty)
- one chunk per encounter, with any condition linked to that encounter
- one claim chunk per encounter

Every chunk is linked to the subject `patient` plus the patient id. The store is a SQLite file in the temp folder, with a fixed 32 byte wrapping key so the scope key can be opened again in that process. The scope key itself is random, so receipt bytes change from run to run. The counts do not.

The pipeline is the default near duplicate setup: SimHash distance 3, MinHash 0.85, guards on. The embedder is a counter, not a model.

All 400 demographic chunks had a name, a street, and an SSN field.

## Machine

| | |
| --- | --- |
| OS | Ubuntu 24.04.5 LTS |
| CPU | 4 vCPU, Intel Xeon, family 6 model 207 |
| RAM | 15 GiB |
| SDK | .NET SDK 10.0.404 |
| runtime | .NET 10.0.15 |
| store | SQLite, Microsoft.Data.Sqlite 8.0.33 |

## Before Rechunk and after

Before Rechunk, every chunk is embedded and the text is stored as written. After Rechunk, duplicates are skipped, and a mask or block policy can change the text that is stored. On this slice the built-in rules found nothing, so mask and block did not change a chunk.

| | chunks | sent to the embedder | dedup skips | blocked | unmasked PII chunks sent | ms |
| --- | --- | --- | --- | --- | --- | --- |
| Before, scan off | 20752 | 20752 | 0 | 0 | 0 | 23865 |
| After, mask | 20752 | 20752 | 0 | 0 | 0 | 26233 |
| After, block | 20752 | 20752 | 0 | 0 | 0 | 27335 |

An unmasked PII chunk is a text the embedder received that the built-in detector still flags. That count is 0 on every row, including the row with the scan off. The in memory dedup pass on the same chunks also saved 0 (1205 ms). These records do not repeat each other.

The 0 is not a claim that the text has no personal data. All 400 demographic chunks contain a name, a street address, and an SSN field, and those strings are what gets embedded on every row. The built-in rules do not look for names or streets. The SSN rule rejects area numbers 000, 666, and 9xx, and this slice produced no SSN finding, so the values in that column did not pass the rule. Drivers license numbers and passport numbers are not built-in types either.

Mask replaced nothing, because there was no finding to replace. Block dropped nothing, for the same reason. A detector that finds names and addresses would be a different run. This one did not.

## Access, erase, and the receipt

I measured these on the mask ingest, which is the same stored text as the scan-off ingest.

| | |
| --- | --- |
| access reports | 400 |
| access total | 2296.28 ms |
| access min, median, max | 3.69 ms, 5.15 ms, 16.19 ms |
| erases | 400 |
| chunks removed | 20752 |
| receipts that verified | 400 |
| leftover chunks | 0 |
| erase total | 46023.76 ms |
| erase min, median, max | 1.98 ms, 44.60 ms, 2981.31 ms |

Each receipt is HMAC-SHA256 under the scope key. `VerifyErasureReceiptAsync` returned true for all 400. I changed one signature to zeros and verification returned false.

After each erase, the access report for that patient had 0 chunks. The sum of `ChunksRemoved` is 20752, which is every chunk that was embedded. The receipt lists ids for the caller to delete in their own vector store. Rechunk does not delete that store. In this run the counter's sink was asked to drop those ids, and the subject index was empty afterwards.

## What this does not show

It does not show that a real medical record would be masked. The rules missed the name, the address, and the SSN column on this synthetic file. It does not score retrieval. The 400 patients are a fixed slice, not all of the zip. Erase times include the SQLite work for that subject, and the slowest one was 2981.31 ms.

## Reproduce

```
dotnet run -c Release -f net10.0 --project benchmarks/Rechunk.RealData -- --healthcare
```

The runner downloads the zip into the temp folder and checks the SHA-256. Do not commit the zip.

## Source and terms

The CSV is the Synthea 10k COVID sample published by the MITRE Corporation from https://synthetichealth.github.io/downloads.html . Use of the data is under https://synthea.mitre.org/terms . It is synthetic. No file from it is committed here.
