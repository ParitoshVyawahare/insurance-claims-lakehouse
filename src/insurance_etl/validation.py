"""Reusable validation functions: flag bad rows instead of deleting them."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

FAILED = "_failed_rules"
EMPTY = F.array().cast("array<string>")


def _ensure_failed_col(df: DataFrame) -> DataFrame:
    """Add an empty _failed_rules list to every row if it isn't there yet."""
    if FAILED not in df.columns:
        df = df.withColumn(FAILED, EMPTY)
    return df


def flag_cast_failures(df: DataFrame) -> DataFrame:
    """Turn cast_columns' _cast_failures into rule failures like 'cast_failed:claim_date'."""
    df = _ensure_failed_col(df)
    if "_cast_failures" not in df.columns:
        return df
    tagged = F.transform(F.col("_cast_failures"), lambda c: F.concat(F.lit("cast_failed:"), c))
    return df.withColumn(FAILED, F.concat(F.col(FAILED), tagged)).drop("_cast_failures")


def apply_rules(df: DataFrame, rules: list) -> DataFrame:
    """
    rules = [{"name": "...", "condition": "<SQL that must be TRUE for a good row>"}]
    A row fails a rule if the condition is FALSE or NULL (unknown counts as failing).
    """
    df = _ensure_failed_col(df)
    if not rules:
        return df
    checks = [F.when(~F.coalesce(F.expr(r["condition"]), F.lit(False)), F.lit(r["name"]))
              for r in rules]
    new_failures = F.filter(F.array(*checks), lambda x: x.isNotNull())
    return df.withColumn(FAILED, F.concat(F.col(FAILED), new_failures))


def check_foreign_key(df: DataFrame, parent_df: DataFrame,
                      fk_col: str, parent_key: str, rule_name: str) -> DataFrame:
    """Flag rows whose foreign key has no matching row in the parent table (orphans)."""
    df = _ensure_failed_col(df)
    parents = parent_df.select(F.col(parent_key).alias("__pk")).distinct()
    joined = df.join(parents, df[fk_col] == parents["__pk"], "left")
    fail = F.when(F.col("__pk").isNull(), F.array(F.lit(rule_name))).otherwise(EMPTY)
    return joined.withColumn(FAILED, F.concat(F.col(FAILED), fail)).drop("__pk")


def check_against_parent(df: DataFrame, parent_df: DataFrame, fk_col: str, parent_key: str,
                         parent_cols: list, condition: str, rule_name: str) -> DataFrame:
    """
    Rules that need a column from another table.
    Example: claim_date >= parent_start_date (the policy's start date).
    Parent columns are available in the condition as parent_<column>.
    """
    df = _ensure_failed_col(df)
    p = (parent_df.select(F.col(parent_key).alias("__pk"),
                          *[F.col(c).alias(f"parent_{c}") for c in parent_cols])
                  .dropDuplicates(["__pk"]))      # one row per key, so the join can't multiply rows
    joined = df.join(p, df[fk_col] == p["__pk"], "left")
    bad = F.col("__pk").isNotNull() & ~F.coalesce(F.expr(condition), F.lit(False))
    fail = F.when(bad, F.array(F.lit(rule_name))).otherwise(EMPTY)
    return (joined.withColumn(FAILED, F.concat(F.col(FAILED), fail))
                  .drop("__pk", *[f"parent_{c}" for c in parent_cols]))


def split_valid_invalid(df: DataFrame):
    """Valid rows go on to silver; invalid rows (with reasons) go to quarantine."""
    valid = df.filter(F.size(F.col(FAILED)) == 0).drop(FAILED)
    invalid = df.filter(F.size(F.col(FAILED)) > 0)
    return valid, invalid