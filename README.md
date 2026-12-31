# Card-Pipeline-ETL

A batch ETL pipeline in PySpark that takes card transactions through landing, bronze, silver and gold. It loads one
day at a time, can be rerun without creating duplicates, checks its own work after every layer, and stops with a
clear message when something does not add up.

It processes 1,852,394 transactions from 999 cards across 730 daily files, on one Windows laptop.

| | |
|---|---|
| Rows in, rows out | 1,852,394 in bronze = 1,852,394 in silver + 0 rejected |
| Second run | 0 batches loaded, every table unchanged |
| Data quality | 12 of 12 checks passed on both runs |
| Tests | 50 passed |
| One new day vs full reload | 333 s vs 1,884 s, 5.7 times faster |

![Rows per layer](charts/rows_per_layer.png)

*Silver kept every bronze row, because this dataset is clean. Gold boils 1.85 million rows down to 2,436.*

## Contents

- [The data](#the-data)
- [Architecture](#architecture)
- [Setup](#setup)
- [How to run](#how-to-run)
- [Folder structure](#folder-structure)
- [The pipeline, step by step](#the-pipeline-step-by-step)
- [Proof that reruns are safe](#proof-that-reruns-are-safe)
- [Data quality design](#data-quality-design)
- [Tests](#tests)
- [Benchmark](#benchmark)
- [Limitations](#limitations)
- [Next steps](#next-steps)

## The data

The source is the Sparkov simulated credit card dataset: `fraudTrain.csv` (1,296,675 rows) and `fraudTest.csv`
(555,719 rows), covering 2019-01-01 to 2020-12-31. Each row is one card purchase, with the cardholder, the merchant,
both locations and a fraud label. The people and card numbers are made up.

Two big CSVs are an awkward way to practise pipeline work, because in a real job the data keeps arriving. So the
first step splits them into one file per transaction date, the way a card processor might deliver them overnight.
From then on the pipeline only sees daily drops, and has to deal with what comes with that: knowing which days it has
already loaded, picking up new ones, and replacing a day when a corrected file is sent.

The CSVs and everything the pipeline writes are kept out of Git.

## Architecture

```mermaid
flowchart LR
    src["Source CSVs<br/>1,852,394 rows"] --> land["Landing<br/>730 daily drop files"]
    land --> bronze["Bronze<br/>raw text + lineage"]
    bronze --> silver["Silver<br/>typed, cleaned, unique"]
    bronze --> rejects["silver_rejects<br/>raw row + reason"]
    silver --> daily["daily_summary"]
    silver --> category["category_summary"]
    silver --> card["card_summary"]
    silver --> merchant["merchant_summary"]
    subgraph gold["Gold"]
        daily
        category
        card
        merchant
    end
    checks{{"Data quality checks<br/>after every layer"}} -.-> bronze
    checks -.-> silver
    checks -.-> gold
    ckpt[("Checkpoint<br/>batches already loaded")] -.-> bronze
    ckpt -.-> silver
    ckpt -.-> gold
```

| Layer | What it holds | Partitioned by | How it is refreshed |
|---|---|---|---|
| Landing | CSV lines exactly as they came | one folder per day | new files |
| Bronze | every raw field as text, plus where and when it was loaded | `ingest_date` | affected days overwritten |
| Silver | typed and cleaned rows, one per `trans_num` | `ingest_date` | affected days overwritten |
| `silver_rejects` | rows that broke a rule, with the reason | `ingest_date` | affected days overwritten |
| Gold `daily_summary` | one row per day | `txn_date` | affected days overwritten |
| Gold, other three | one row per category, card or merchant | not partitioned | rebuilt from silver when anything changed |

The last three gold tables are totals over all history, so a new day can change any of their rows. Rebuilding them
from the few silver columns they need is simple and always correct.

Every column and rule is described in the [data dictionary](docs/data_dictionary.md).

