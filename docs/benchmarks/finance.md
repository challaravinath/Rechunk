# Finance: Gretel synthetic PII, English

One .NET 10 run of the built-in PII rules on the English split of Gretel's synthetic finance set. The file is not in this repo.

## Machine

| | |
| --- | --- |
| OS | Ubuntu 24.04.5 LTS |
| CPU | 4 vCPU, Intel Xeon, family 6 model 207 |
| RAM | 15 GiB |
| SDK | .NET SDK 10.0.404 |
| runtime | .NET 10.0.15 |

## Gretel synthetic finance, English

| | |
| --- | --- |
| page | https://huggingface.co/datasets/gretelai/synthetic_pii_finance_multilingual |
| file | https://huggingface.co/datasets/gretelai/synthetic_pii_finance_multilingual/resolve/main/data/English_train-00000-of-00001.parquet |
| sha256 | `2858af81ec59d8528f81059facb099ac33e6b47caf2501da3eac113bccfee9c7` |
| license | Apache-2.0 |
| rows | 26019, the whole English file |
| documents with a labeled span | 23093 |
| labeled spans | 118965 |
| spans with a bad offset | 0 |

`pii_spans` is a JSON list of `start`, `end`, and `label` into `generated_text`. I ran `BuiltInPiiDetector` on every document. A span counts as overlapped when any finding touches that character range. A finding counts as on a label when the finding's own range touches a span of that label. Those two counts are not the same number.

### Before Rechunk and after

Before Rechunk, the document is stored as written, so every labeled span value is still in the text. After a mask policy, the pipeline replaces a finding with a placeholder and fingerprints that text. After a block policy, a document with any built-in finding is not stored.

| | documents | labeled spans still present as text | documents blocked | documents stored that still have a labeled span |
| --- | --- | --- | --- | --- |
| Before Rechunk | 26019 | 118965 | 0 | 23093 |
| After, mask | 26019 | 112495 | 0 | 23093, but 5687 documents had their text changed |
| After, block | 26019 | the blocked ones are not stored | 5687 | 17453 |

Mask changed 5687 documents, which is also the number of documents that had a built-in finding (12245 findings). Of the 112495 span values still in the masked text, 58 belonged to a span the detector had overlapped and 112437 did not. A value can remain when the same characters also sit outside the masked span. I counted substrings, not a second pass of the detector.

Block keeps a document only when the detector reports nothing. 17453 of those documents still contain at least one labeled span. Those spans are the ones the rules do not catch.

### What the rules caught

6528 of 118965 labeled spans overlapped a built-in finding. 5687 documents had at least one finding.

| label | spans | overlapped | missed |
| --- | --- | --- | --- |
| name | 32535 | 86 | 32449 |
| company | 31864 | 56 | 31808 |
| street_address | 20057 | 3 | 20054 |
| date | 8265 | 0 | 8265 |
| phone_number | 4782 | 2131 | 2651 |
| email | 2559 | 2411 | 148 |
| time | 2216 | 2 | 2214 |
| first_name | 1454 | 4 | 1450 |
| date_of_birth | 1328 | 0 | 1328 |
| swift_bic_code | 1054 | 2 | 1052 |
| customer_id | 958 | 0 | 958 |
| last_name | 926 | 2 | 924 |
| employee_id | 814 | 0 | 814 |
| bban | 803 | 0 | 803 |
| iban | 784 | 740 | 44 |
| credit_card_security_code | 751 | 2 | 749 |
| bank_routing_number | 733 | 1 | 732 |
| passport_number | 727 | 2 | 725 |
| account_pin | 726 | 0 | 726 |
| credit_card_number | 679 | 284 | 395 |
| ssn | 675 | 591 | 84 |
| driver_license_number | 665 | 0 | 665 |
| ipv4 | 641 | 0 | 641 |
| ipv6 | 545 | 0 | 545 |
| date_time | 510 | 0 | 510 |
| user_name | 509 | 62 | 447 |
| api_key | 497 | 146 | 351 |
| password | 461 | 3 | 458 |
| local_latlng | 447 | 0 | 447 |

| built-in type | findings | on the matching label | on some other label | on no label |
| --- | --- | --- | --- | --- |
| aadhaar | 30 | 0 | 19 | 11 |
| api_key | 160 | 157 | 2 | 1 |
| card | 285 | 266 | 1 | 18 |
| email | 7737 | 2368 | 205 | 5164 |
| iban | 735 | 731 | 1 | 3 |
| phone | 2642 | 2122 | 0 | 520 |
| ssn | 656 | 591 | 3 | 62 |

The matching labels I used are email, phone to `phone_number`, ssn, card to `credit_card_number`, iban, and api_key. This file has no Aadhaar or PAN label. PAN had no findings. Aadhaar's 30 findings are false for this set: 19 touched some other label and 11 touched none.

What the built-in rules catch on this file, in round numbers from the table: most labeled emails (2411 of 2559), most IBANs (740 of 784), most SSNs (591 of 675), about half of the phone numbers (2131 of 4782), under half of the card numbers (284 of 679), and under a third of the API keys (146 of 497).

What they do not catch, and what needs a pattern or a service of your own: names, first names, last names, company names, street addresses, dates, dates of birth, customer ids, employee ids, BBANs, routing numbers, passport numbers, driver license numbers, account pins, card security codes, passwords, IP addresses, and usernames. A few of those labels show a handful of overlaps. That is a finding of some other type touching the span, not a rule for that label.

Email findings are the noisy row. 5164 of 7737 email findings did not touch any labeled span. I did not read them one by one. They are either addresses the file did not label, or strings the email rule should have left alone. I am not calling that 5164 a precision score.

## What this does not show

This does not say the built-in rules are enough for finance text. Most labeled spans are names, companies, and streets, and the rules miss those. The email row has thousands of findings on unlabeled text, and I did not score them by hand. This run does not score answer quality.

## Reproduce

```
dotnet run -c Release -f net10.0 --project benchmarks/Rechunk.RealData -- --finance
```

The parquet lands in the temp folder. The runner checks the SHA-256. Do not commit the file.

## Source and license

Gretel synthetic PII finance (`synthetic_pii_finance_multilingual`) is published by Gretel at the page above under the Apache-2.0 license. No rows from it are committed here.
