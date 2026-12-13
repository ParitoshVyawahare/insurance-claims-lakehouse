"""Reusable cleansing functions for the silver layer."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def standardize_text(df: DataFrame, columns: list) -> DataFrame:
    """Trim spaces and upper-case text columns:  '  closed ' -> 'CLOSED'."""
    for c in columns:
        df = df.withColumn(c, F.upper(F.trim(F.col(c))))
    return df


def normalize_email(df: DataFrame, column: str = "email") -> DataFrame:
    """Emails compare case-insensitively, so store them lower-case and trimmed."""
    return df.withColumn(column, F.lower(F.trim(F.col(column))))


def cast_columns(df: DataFrame, type_map: dict) -> DataFrame:
    """
    Convert text columns to real types (bronze stored everything as text).

    try_cast returns NULL instead of failing on bad values like 'N/A'.
    So nothing is silently lost, any value that was present but could not
    be converted is recorded in a _cast_failures column. Validation will
    quarantine those rows later.
    """
    select_exprs, failure_exprs = [], []
    for c in df.columns:
        if c in type_map:
            converted = F.expr(f"try_cast(`{c}` AS {type_map[c]})")
            select_exprs.append(converted.alias(c))
            failure_exprs.append(F.when(F.col(c).isNotNull() & converted.isNull(), F.lit(c)))
        else:
            select_exprs.append(F.col(c))

    if failure_exprs:
        failures = F.filter(F.array(*failure_exprs), lambda x: x.isNotNull())
    else:
        failures = F.array().cast("array<string>")
    return df.select(*select_exprs, failures.alias("_cast_failures"))


def drop_exact_duplicates(df: DataFrame,
                          ignore_cols=("_source_file", "_ingested_at")) -> DataFrame:
    """Remove rows that are identical in every business column."""
    subset = [c for c in df.columns if c not in ignore_cols]
    return df.dropDuplicates(subset)


def keep_latest(df: DataFrame, keys: list, order_col: str = "updated_at") -> DataFrame:
    """
    Keep one row per key: the most recently updated one.
    Example: claim 123 appears twice -> keep the row with the newest updated_at.
    """
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1)
              .drop("_rn"))