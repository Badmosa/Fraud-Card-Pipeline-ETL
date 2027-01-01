# Fraud-Card-Pipeline-ETL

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

## Setup

You need Python 3.12 and Java 17.

```bash
git clone https://github.com/Badmosa/Fraud-Card-Pipeline-ETL.git
cd Fraud-Card-Pipeline-ETL
pip install -r requirements.txt
```

Put `fraudTrain.csv` and `fraudTest.csv` in `~/card-fraud-transactions/data/`, or change `SOURCE_DIR` in
[src/config.py](src/config.py).

### Running Spark on Windows

Every script starts with these lines, because Spark needs them before it launches:

```python
import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"
```

- **Hadoop.** Spark writes files through Hadoop, which on Windows needs `winutils.exe` and `hadoop.dll`. Put both in
  `C:\hadoop\bin`. Without them, the first Parquet write fails.
- **Hostname.** Spark uses the computer's name in its internal address, and a name with an underscore is not a valid
  one. Using `localhost`, and pinning the driver to `127.0.0.1`, avoids the problem.
- **Slow writes.** With the `hadoop.dll` on this machine, Hadoop starts `winutils.exe` for every file it creates, and
  the pipeline creates thousands. Turning off the `.crc` sidecar files cut a 60-partition write from about 50 to 27
  seconds. The setting is `spark.hadoop.fs.file.impl` in `get_spark()`.
- **No Python workers.** `spark.createDataFrame` on a Python list starts extra Python processes, which timed out when
  the laptop was short of memory. The pipeline builds its few small tables inside the JVM instead.

### Dividing by zero in Spark 4

Spark 4 turns ANSI mode on, so dividing by zero raises an error where older versions quietly returned null. Every rate
and average here uses `F.try_divide`, which returns null for that row and lets the job carry on.

## How to run

Split the source into daily files. You only need to do this once:

```bash
python -m src.landing
```

Then run the pipeline:

```bash
python run_pipeline.py --layer all
```

Other ways to run it:

```bash
# One layer, for a range of drop dates
python run_pipeline.py --layer silver --start-date 2020-12-01 --end-date 2020-12-31

# Reload days that are already done
python run_pipeline.py --layer all --start-date 2020-12-31 --end-date 2020-12-31 --force
```

| Argument | Values | Default |
|---|---|---|
| `--layer` | `bronze`, `silver`, `gold`, `all` | `all` |
| `--start-date`, `--end-date` | drop dates, `YYYY-MM-DD` | every day available |
| `--force` | reload even if nothing changed | off |

Each step is logged with its row counts and time, to the screen and to `output/logs/`. The exit code is 0 when
everything passed, 2 when a data quality check failed, and 1 for any other error, so a scheduler can tell them apart.

The tests, benchmark and pictures have their own commands:

```bash
python -m pytest
python -m src.benchmark
python -m src.table_image
python -m src.charts
```

## Folder structure

```text
Fraud-Card-Pipeline-ETL/
├── run_pipeline.py          the one entry point
├── src/
│   ├── config.py            paths, Spark session, checkpoint, partition overwrite
│   ├── landing.py           split the CSVs into daily drops
│   ├── bronze.py            raw load with lineage columns
│   ├── silver.py            cleaning rules, deduplication, rejects
│   ├── gold.py              the four summary tables
│   ├── dq_checks.py         checks after each layer
│   ├── benchmark.py         timing tests
│   ├── table_image.py       result tables as images
│   └── charts.py            charts
├── tests/                   pytest suite on tiny samples
├── images/                  table images used below
├── charts/                  charts used below
├── docs/data_dictionary.md  every column and rule
├── requirements.txt
├── data/                    landing files (not in Git)
└── output/                  bronze, silver, gold, logs (not in Git)
```

## The pipeline, step by step

### 1. Landing

![Landing summary](images/landing_summary.png)

All 1,852,394 source rows made it into the drop files, copied byte for byte. There are 730 drops rather than 731
because the simulator produced nothing for 29 February 2020, so the missing day comes from the source and not from
the split.

### 2. Bronze

![Bronze summary](images/bronze_summary.png)

Bronze stores the 23 source fields as plain text and adds the batch id, the source file, the load time and the ingest
date. Keeping text means a bad value like `abc` in the amount column survives, and can be shown in the rejects table
later instead of silently becoming null.

### 3. Silver

![Silver summary](images/silver_summary.png)

Silver gives every field a proper type, removes the `fraud_` prefix that every merchant name carries, drops the row
number, and adds the date, hour, night flag, age and distance to the merchant. The amount is stored as a decimal, so
totals can be compared to the cent.

![Rejected rows by rule](images/silver_rejects.png)

No rows broke a rule, which says the simulator writes clean data. The rules are still worth having, and the
[tests](#tests) feed them broken rows to show each one works.

A few choices behind the rules:

- "Future date" means dated after the drop that delivered the row. Comparing with today's clock would make the same
  file pass or fail depending on when it was run.
- Only rows that pass the other rules compete in the deduplication, so a broken copy cannot push out a good one.
- A new batch is also checked against the ids already in silver, so a transaction sent again weeks later is caught.

### 4. Gold

![Gold tables](images/gold_tables.png)

The four tables cut the same data in different ways, so they must all add up to the same transactions, amount and
fraud count. They do.

![Busiest days](images/gold_daily.png)

`daily_summary` has one row per day. The five busiest days all fall between 30 November and mid-December, and the
busiest of all, 30 November 2020, had no fraud.

![Category summary](images/gold_category.png)

`category_summary` shows online shopping with the highest fraud rate at 1.59%, about ten times the rate for health and
fitness.

![Fraud rate by category](charts/fraud_by_category.png)

Four of the 14 categories sit above the overall rate of 0.52%, and between them they hold 69% of all fraud transactions.

![Highest-spending cards](images/gold_card.png)

`card_summary` holds spend, average ticket, fraud count and active days per card. The top five cards each made more
than 4,300 purchases and were used on over 720 of the 730 days. Card numbers are masked here, even though they are
synthetic.

![Merchants with the most fraud](images/gold_merchant.png)

`merchant_summary` ranks differently by count and by rate: Kilback LLC has the most fraud transactions, but Kozey-Boehm
has more than twice its fraud rate.

![Daily volume and fraud rate](charts/daily_volume.png)

December averages about 4,500 transactions a day, the most of any month, with a fraud rate below the overall 0.52%
in both years. The saw-tooth in the daily line is the weekly pattern.

### 5. Orchestration

![Full run](images/pipeline_run.png)

A full load from the landing files took just under 32 minutes, with checks after every layer. Silver is the slowest
step because it removes duplicates across all the rows and then writes 730 partitions.

## Proof that reruns are safe

Running the same command a second time, straight after the first:

![Second run](images/pipeline_rerun.png)

The second run found all 730 batches already done and wrote nothing. Almost all of its four minutes went on the
quality checks, which look at the full tables every time.

![Tables after run 1 and run 2](images/incremental_proof.png)

Every table has the same number of rows after both runs, and the silver amount and fraud count match too.

How it works:

- A small checkpoint file records each day's batch id, row count and a fingerprint of the file's contents. A day is
  loaded only if it is new or its file has changed, so a corrected file is picked up on its own.
- Silver and gold remember which version of the layer before them they were built from. Reloading a bronze day marks
  that day as out of date further down.
- A load overwrites only the partitions for the days it is processing. Loading a day twice replaces it instead of
  adding to it.
- The checkpoint is saved after the data. If a run dies halfway, the next one simply redoes those days.

Skipping work is the easy half of that, so the reload was tested too. Forcing the last three days through
all layers again (`--force`, 12,600 rows) left every count, the total amount and the fraud count exactly as they were.

## Data quality design

![Data quality results](images/dq_results.png)

Each check compares an expected value with an actual one and stores both. The gold checks compare transactions, amount
and fraud count together, so a table with the right row count and the wrong money would still fail.

![Checks across both runs](charts/dq_results.png)

All 12 checks passed on the first run and again on the second.

| After | What is checked | What it would catch |
|---|---|---|
| Bronze | rows match the landing files, in total and day by day; lineage columns are filled | a half-loaded or missing file |
| Silver | silver + rejects = bronze, in total and day by day; no duplicate ids; no nulls in key columns | rows lost while cleaning, or loaded twice |
| Gold | every table adds up to silver; one row per day in `daily_summary` | a stale or partly refreshed summary |

The day-by-day checks matter because two errors can cancel out in a total: one day short by ten rows and another over
by ten still adds up.

Results are written to the `dq_results` table before anything is raised, so a failed run leaves a record. Then the
pipeline stops before the next layer and names what broke. This is the message from a test that deletes a silver
partition on purpose:

```text
DataQualityError: silver: 2 of 4 checks failed: Silver + rejects equal bronze (expected 4, got 2);
Days where the counts differ (expected 0, got 1)
```

## Tests

The suite has 50 tests that run on a handful of made-up rows. They cover:

- the distance function, against distances that can be worked out by hand;
- every reject rule, including values right on the boundary;
- night hours, birthdays, the merchant prefix and duplicates;
- the whole pipeline on small drop files: a second run, a forced reload, a new day, a transaction sent twice, a late
  one, and a corrected file;
- the failures: a deleted partition, a duplicated file, a gold table that drifted, and a changed header all stop the
  run.

## Benchmark

Three runs of each test on an Intel i5-1035G1 laptop with 8 GB of memory and other apps open. The figures are medians,
and Spark's start-up time is left out.

![Benchmark comparison](charts/benchmark_comparison.png)

*Incremental loading clearly pays off. Partitioning by date does not, for reads at this size.*

### Full reload or one new day?

![Load benchmark](images/benchmark_load.png)

Loading one new day (3,377 rows) took 333 seconds against 1,884 for everything, or 5.7 times faster. The third
incremental run was much slower than the other two, so treat that as a rough figure.

One day is 1/730 of the data, so why not faster still? The quality checks read the whole table whatever was loaded, and
they took 176 of the 333 seconds in the median run. Rebuilding the three all-history gold tables adds more. Counting
only the loading, one day took 157 seconds against 1,557, about ten times faster.

### Does partitioning by date speed up a one-day query?

![Query benchmark](images/benchmark_query.png)

No, not here. The one-day query took 12.2 seconds on the partitioned table and 1.0 second on the same rows in 8 plain
files. Nearly all of that is Spark opening the table, which means going through 730 folders before it can read
anything.

Once the table was open, the one-day query itself was quicker on the partitioned table (0.53 against 0.85 seconds),
because Spark skipped the other days. The saving is far smaller than the cost of finding the files. Reading all days
was slower as well, since 730 small files take more work than 8 larger ones. With much more data per day the balance
could tip the other way, but this test does not show that.

The tables stay partitioned because the incremental loads depend on it: replacing one day means replacing one folder.
That is a reason to partition for writing, and not a claim that it makes reading faster.

## Limitations

- **The data is simulated.** The fraud patterns come from a generator, so the rates here say nothing about real card
  fraud. It is also cleaner than real data, which is why nothing was rejected.
- **The daily feed is simulated too.** The files are cut by transaction date, so in the real run no transaction ever
  arrives late. Late and repeated rows are only covered by the tests.
- **It runs on one laptop in local mode.** The timings show how the options compare on this machine while it was doing
  other things. They are not a guide to how a cluster would behave.
- **A day is a small partition.** At about 2,500 rows a day, daily partitions make a lot of small files. It suits the
  incremental loads, and the benchmark shows what it costs.
- **Plain Parquet has no transactions.** Someone reading a table in the middle of a load could see it half replaced,
  and two runs at the same time would get in each other's way.

## Next steps

- **Airflow** to run it each day, with one task per layer, retries, and an alert on exit code 2.
- **Delta Lake** for atomic writes, `MERGE` on `trans_num` in place of partition overwrites, and the ability to look
  back at earlier versions.
- **Streaming**, reading drops with Structured Streaming as they land instead of waiting for a batch.
- Monthly partitions, or compacting older days, to cut down the number of small files.
