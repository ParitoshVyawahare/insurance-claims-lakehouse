"""Silver pipeline: bronze -> cleanse -> validate -> MERGE into silver + quarantine bad rows."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from insurance_etl import cleansing as cl
from insurance_etl import validation as vl
from insurance_etl.config import TABLE_CONFIG


def merge_upsert(spark, df, target, keys, order_col="updated_at"):
    """Insert new keys; update existing keys only when the incoming row is newer."""
    if not spark.catalog.tableExists(target):
        df.write.format("delta").saveAsTable(target)      # first run: create the table
        return "CREATED"

    match = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, target).alias("t")
        .merge(df.alias("s"), match)
        .whenMatchedUpdateAll(condition=f"s.{order_col} > t.{order_col}")
        .whenNotMatchedInsertAll()
        .execute())
    return "MERGED"


def write_quarantine(spark, invalid, table, batch_id, catalog):
    """Store bad rows from any table in one shared table, with the reasons they failed."""
    target = f"{catalog}.ops.quarantine"
    record_cols = [c for c in invalid.columns if c != "_failed_rules"]
    q = invalid.select(
        F.lit(table).alias("table_name"),
        F.lit(batch_id).alias("batch_id"),
        F.col("_failed_rules").alias("failed_rules"),
        F.to_json(F.struct(*record_cols)).alias("record"),   # the whole bad row, as JSON text
        F.current_timestamp().alias("quarantined_at"),
    )
    if spark.catalog.tableExists(target):
        (q.write.format("delta").mode("overwrite")
           .option("replaceWhere", f"table_name = '{table}' AND batch_id = '{batch_id}'")
           .saveAsTable(target))
    else:
        q.write.format("delta").saveAsTable(target)


def process_table(spark, catalog, batch_id, table):
    """Run the full silver flow for one table, driven entirely by its config."""
    cfg = TABLE_CONFIG[table]
    df = spark.table(f"{catalog}.bronze.{table}").filter(F.col("_batch_id") == batch_id)

    bronze_rows = df.count()
    if bronze_rows == 0:      # not every batch has every table
        return {"table": table, "status": "SKIPPED (no rows)",
                "bronze_rows": 0, "valid_rows": 0, "quarantined_rows": 0}

    # 1. Cleanse
    df = cl.standardize_text(df, cfg.get("text_cols", []))
    if cfg.get("email_col"):
        df = cl.normalize_email(df, cfg["email_col"])
    df = cl.cast_columns(df, cfg["types"])
    df = cl.drop_exact_duplicates(df)
    df = cl.keep_latest(df, cfg["keys"])

    # 2. Validate
    df = vl.flag_cast_failures(df)
    df = vl.apply_rules(df, cfg.get("rules", []))
    for fk in cfg.get("foreign_keys", []):
        parent = spark.table(f"{catalog}.silver.{fk['parent']}")
        df = vl.check_foreign_key(df, parent, fk["column"], fk["parent_key"], fk["rule"])
    for pc in cfg.get("parent_checks", []):
        parent = spark.table(f"{catalog}.silver.{pc['parent']}")
        df = vl.check_against_parent(df, parent, pc["column"], pc["parent_key"],
                                     pc["parent_cols"], pc["condition"], pc["rule"])

    # 3. Split
    valid, invalid = vl.split_valid_invalid(df)
    valid = valid.withColumn("_silver_loaded_at", F.current_timestamp())
    valid_rows, quarantined_rows = valid.count(), invalid.count()

    # 4. Write
    status = merge_upsert(spark, valid, f"{catalog}.silver.{table}", cfg["keys"])
    write_quarantine(spark, invalid, table, batch_id, catalog)

    return {"table": table, "status": status, "bronze_rows": bronze_rows,
            "valid_rows": valid_rows, "quarantined_rows": quarantined_rows}