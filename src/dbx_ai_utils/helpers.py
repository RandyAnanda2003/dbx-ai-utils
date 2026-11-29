"""Working with AI Function results after they are computed."""

import re
from collections.abc import Sequence

from pyspark.sql import DataFrame

from dbx_ai_utils._resolve import error_columns
from dbx_ai_utils._sql import quote_identifier

_VARIANT_PATH = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")


def variant_path_sql(column: str, path: str) -> str:
    if not _VARIANT_PATH.match(path):
        raise ValueError(
            f"path must be dot-separated field names like 'response.items', got {path!r}"
        )
    return f"{quote_identifier(column, max_parts=1)}:{path}"


def explode_variant(
    df: DataFrame,
    column: str,
    path: str,
    *,
    alias: str = "item",
    keep_columns: Sequence[str] | None = None,
) -> DataFrame:
    """One row per element of the array at ``path`` inside the VARIANT ``column``.

    Keeps every other column by default (or only ``keep_columns``). Rows whose array is
    missing, NULL or empty produce no output rows.
    """
    kept = (
        list(keep_columns) if keep_columns is not None else [c for c in df.columns if c != column]
    )
    exploded = (
        f"explode(CAST({variant_path_sql(column, path)} AS ARRAY<VARIANT>)) AS "
        f"{quote_identifier(alias, max_parts=1)}"
    )
    return df.selectExpr(*(quote_identifier(c, max_parts=1) for c in kept), exploded)


def split_errors(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split rows into (every step succeeded, some step failed) using the ``*_error`` columns."""
    columns = error_columns(df)
    if not columns:
        raise ValueError(f"no *_error columns found; columns are {df.columns}")
    all_ok = " AND ".join(f"{quote_identifier(c, max_parts=1)} IS NULL" for c in columns)
    return df.where(all_ok), df.where(f"NOT ({all_ok})")
