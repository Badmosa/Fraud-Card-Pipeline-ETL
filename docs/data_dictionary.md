# Data dictionary

Column types and rules for every table the pipeline writes. Paths are relative to `output/`.

## Bronze: `bronze/transactions`

Partitioned by `ingest_date`. The 23 source columns are stored as text, exactly as they arrived. The first
source column has no name in the CSV, so it is called `_c0`.

| Added column | Type | Meaning |
|---|---|---|
| `ingest_date` | date | Date of the landing folder the row came from |
| `_batch_id` | string | One batch per daily drop, for example `batch_20190101` |
| `_source_file` | string | Drop folder and file name |
| `_ingested_at` | timestamp | When the load ran (UTC) |

## Silver: `silver/transactions`

Partitioned by `ingest_date`. One row per `trans_num`.

| Column | Type | Notes |
|---|---|---|
| `trans_num` | string | Transaction id, unique |
| `cc_num` | string | Card number. Kept as text because it is an id, not a quantity |
| `txn_ts` | timestamp | From `trans_date_trans_time` |
| `txn_date`, `txn_hour` | date, int | Taken from `txn_ts` |
| `is_night` | boolean | Hour is 22 or later, or 3 or earlier |
| `merchant` | string | Leading `fraud_` removed. Every source merchant has it, so it carries no signal |
| `category`, `gender`, `first`, `last`, `job` | string | As received |
| `amt` | decimal(12,2) | Decimal, so totals reconcile to the cent |
| `is_fraud` | int | 0 or 1 |
| `dob` | date | Cardholder date of birth |
| `age` | int | Full years on the day of the transaction |
| `street`, `city`, `state`, `zip` | string | `zip` stays text to keep leading zeros |
| `city_pop` | int | Population of the cardholder's city |
| `lat`, `long`, `merch_lat`, `merch_long` | double | Cardholder home and merchant positions, in degrees |
| `distance_km` | double | Haversine distance between the two, Earth radius 6,371 km |
| `unix_time` | bigint | As received. It does not match `txn_ts` in this dataset, so nothing is built on it |
| `ingest_date`, `_batch_id`, `_source_file`, `_ingested_at` | | Carried over from bronze |

## Rejects: `silver/silver_rejects`

Partitioned by `ingest_date`. The raw bronze row plus `reject_reason`. A row gets the first reason that applies:

| Order | `reject_reason` | Applies when |
|---|---|---|
| 1 | `null_key` | `trans_num`, `cc_num`, the timestamp or `is_fraud` is missing or unreadable |
| 2 | `invalid_amount` | The amount is missing, unreadable, zero or negative |
| 3 | `bad_coordinates` | A latitude or longitude is missing, or outside ±90 / ±180 |
| 4 | `future_date` | The transaction is dated after the drop that delivered it |
| 5 | `duplicate_trans_num` | The same `trans_num` is already kept, in this batch or an earlier one |

## Gold: `gold/<table>`

| Table | One row per | Columns |
|---|---|---|
| `daily_summary` | day, partitioned by `txn_date` | `transactions`, `amount`, `fraud_count`, `fraud_rate_pct` |
| `category_summary` | category | the same, plus `avg_ticket` |
| `card_summary` | card | `transactions`, `spend`, `avg_ticket`, `fraud_count`, `active_days` |
| `merchant_summary` | merchant | `transactions`, `amount`, `avg_ticket`, `fraud_count`, `fraud_rate_pct` |

`fraud_rate_pct` is fraud transactions as a percentage of all transactions.

## Data quality log: `dq/dq_results`

One row per check per run, only ever added to: `run_id`, `layer`, `check_name`, `status`, `expected`, `actual`,
`checked_at`.
