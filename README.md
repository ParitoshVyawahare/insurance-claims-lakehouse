# Insurance Claims Lakehouse on Databricks

An end-to-end medallion lakehouse that ingests insurance policy and claims data from two simulated source systems (Oracle and SQL Server), cleans and validates it with reusable PySpark modules, models it into a star schema with an SCD Type 2 dimension, and verifies every run with automated reconciliation checks. The whole pipeline runs as a scheduled Databricks Job.

## Architecture

```
Source extracts (CSV)            11 tables, 2 systems, 2 batches
        │
        ▼
raw.landing (Unity Catalog volume)
        │  01_bronze_all     config-driven ingestion, audit columns, idempotent replaceWhere
        ▼
bronze  (Delta, append-only, full history)
        │  03_silver         reusable cleansing + validation modules, Delta MERGE
        ▼
silver  (Delta, one current row per key)  ──►  ops.quarantine (rejected rows + reasons)
        │
        ├─ 04_gold           star schema: 5 dimensions, 2 facts (partitioned)
        └─ 05_gold_scd2      SCD Type 2 policy dimension (hash-based change detection)
        │
        ▼  07_reconciliation  66 automated checks across all layers
   ops.reconciliation_results
```

**Orchestration:** one Databricks Job, 5 tasks as a DAG (gold and SCD Type 2 run in parallel), with job parameters for catalog and batch.

## Tech stack
Databricks (Free Edition, serverless), Delta Lake, Unity Catalog, PySpark, Spark SQL, Databricks Jobs, Git folders.

## Data
Synthetic insurance data from `data_generator/generate_data.py`, with deliberate quality problems: exact duplicates, messy casing and whitespace, missing emails, orphan foreign keys, negative amounts, and invalid date ranges.

| Batch | Purpose | Rows |
|---|---|---|
| batch_001 | Initial full load | 4,179,412 |
| batch_002 | One week of new and changed records | 164,800 |

## Layers

**Bronze:** one config-driven loader for all 11 tables. Every column is kept as text, and audit columns (`_source_system`, `_batch_id`, `_source_file`, `_ingested_at`) are added. Writes use `replaceWhere` per batch, so reruns never duplicate data.

**Silver:** a reusable Python package (`src/insurance_etl`):
- `cleansing.py`: text standardization, safe type casting with failure tracking, deduplication (exact duplicates and latest-version-per-key via a window function)
- `validation.py`: business rules, foreign-key checks, and cross-table checks; failing rows are quarantined, never deleted
- `config.py`: per-table settings (keys, types, rules, foreign keys) and parent-before-child load order
- `silver.py`: the generic pipeline, with Delta MERGE that only updates when the incoming row is newer

**Gold:** a star schema (`dim_date`, `dim_customer`, `dim_policy`, `dim_provider`, `dim_adjuster`, `fact_claims`, `fact_premium_payments`). Child tables are pre-aggregated before joining to avoid fan-out, and facts are partitioned by year.

**SCD Type 2:** `dim_policy_scd2` tracks policy history with surrogate keys, `valid_from`/`valid_to`/`is_current`, and an md5 hash of tracked columns. The MERGE stages each changed record twice (to expire the old version and insert the new one), and the first version of each record is valid from 1900-01-01, so point-in-time joins cover older facts.

## Results
- **Incremental load (batch_002):** the policies MERGE inserted 5,001 rows and updated 4,957, writing a single 181 KB file thanks to deletion vectors.
- **SCD Type 2:** 3,378 new versions created; 1,579 timestamp-only updates correctly skipped by the hash comparison. Every one of 715,546 claims matches exactly one policy version.
- **Data quality:** rejected rows cascade correctly from policies to claims to payments; 184 claims the source later corrected flowed from quarantine into silver automatically; one late-arriving parent was accepted once its customer arrived.
- **Reconciliation:** 66 checks pass on every run, including a no-silent-loss check proving every bronze record ended up in silver or quarantine, and money reconciled to the cent between silver and gold.
- **Idempotency:** rerunning a full batch through the Job changes nothing.

## Repository structure
```
├── 00_setup                  schemas + landing volume
├── 01_bronze_all             config-driven bronze ingestion
├── 02_test_modules           tests for the cleansing and validation modules
├── 03_silver                 silver pipeline runner
├── 04_gold                   star schema
├── 05_gold_scd2              SCD Type 2 policy dimension
├── 06_incremental_vs_full    experiment: incremental MERGE vs. full reload
├── 07_reconciliation         automated checks across all layers
├── src/insurance_etl/        reusable Python package
└── data_generator/           synthetic data generator (run locally)
```

## How to run
1. Run `data_generator/generate_data.py` locally (`python3 generate_data.py`) to create `landing/batch_001` and `landing/batch_002`.
2. In Databricks, run `00_setup`, then upload the batch folders to `/Volumes/workspace/raw/landing/`.
3. Create a Databricks Job with tasks `01_bronze_all → 03_silver → (04_gold, 05_gold_scd2) → 07_reconciliation` and job parameters `catalog` and `batch_id`.
4. Run it once with `batch_id = batch_001`, then with `batch_002`.

## What I learned
- Incremental MERGE vs. full reload: at small scale, fixed overhead dominates; at scale, MERGE performance depends on pruning (partitioning or clustering the target).
- Incremental loads don't retry quarantined records when a parent arrives late; a full reload or a reprocessing step does.
- SCD Type 2 builds history run by run, so it has to be initialized before changes arrive, and the hash must be computed on cleaned data to avoid false changes.