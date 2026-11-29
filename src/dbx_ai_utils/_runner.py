"""The shared step behind every wrapper: add the AI result, then save it once.

Spark DataFrames are lazy, so every action re-runs the AI Function. When anything is saved
or printed, the result is written to one Delta table first and everything else reads from
that table, so the function is paid for once and every output shows the same values.
"""

import io
import json
import secrets
from collections.abc import Sequence
from datetime import datetime

from databricks.sdk import WorkspaceClient
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dbx_ai_utils._builders import ErrorField, error_sql, guarded_result_sql
from dbx_ai_utils._output import (
    format_example,
    format_summary,
    json_file_name,
    spark_write_mode,
    staging_table_name,
    validate_volume_dir,
)
from dbx_ai_utils._resolve import ERROR_SUFFIX, error_columns
from dbx_ai_utils._sql import quote_identifier
from dbx_ai_utils.config import get_staging_schema
from dbx_ai_utils.errors import (
    StagingSchemaNotConfiguredError,
    StreamingNotSupportedError,
    TableExistsError,
    TooManyJsonFilesError,
    translate_spark_error,
)


def run_ai_step(
    df: DataFrame,
    *,
    function_name: str,
    result_sql: str,
    error_field: ErrorField,
    output_col: str,
    output_table: str | None,
    output_json_dir: str | None,
    show_example: bool,
    write_mode: str,
    source_col: str | None,
    drop_cols: Sequence[str],
    max_json_files: int,
    example_max_chars: int,
    spark: SparkSession,
) -> DataFrame:
    if df.isStreaming:
        raise StreamingNotSupportedError(
            "the convenience wrappers do not accept streaming DataFrames; "
            "use the Column functions in dbx_ai_utils.expr instead"
        )
    spark_mode = spark_write_mode(write_mode)
    json_dir = validate_volume_dir(output_json_dir) if output_json_dir else None

    lazy = _with_result(df, result_sql, error_field, output_col, drop_cols)
    if output_table is None and json_dir is None and not show_example:
        return lazy

    target = _resolve_target(output_table, function_name)
    if write_mode == "error" and spark.catalog.tableExists(target):
        raise TableExistsError(
            f"table {target} already exists; pass write_mode='overwrite' to replace it"
        )
    writer = lazy.write.mode(spark_mode)
    if write_mode == "overwrite":
        # Behave like CREATE OR REPLACE TABLE: a rerun with a new schema must not fail.
        writer = writer.option("overwriteSchema", "true")
    try:
        writer.saveAsTable(target)
    except Exception as exc:
        raise translate_spark_error(exc, function_name) from exc
    result = spark.table(target)

    error_col = f"{output_col}{ERROR_SUFFIX}"
    _print_summary(result, function_name, error_col, target)
    if json_dir is not None:
        _write_json_files(result, output_col, source_col, json_dir, max_json_files)
    if show_example:
        _print_example(result, output_col, error_col, example_max_chars)
    return result


def _with_result(
    df: DataFrame,
    result_sql: str,
    error_field: ErrorField,
    output_col: str,
    drop_cols: Sequence[str],
) -> DataFrame:
    error_col = f"{output_col}{ERROR_SUFFIX}"
    clashing = [col for col in (output_col, error_col) if col in df.columns]
    if clashing:
        raise ValueError(f"column(s) {clashing} already exist; pass a different output_col=")
    upstream = error_columns(df)
    quoted = quote_identifier(output_col, max_parts=1)
    return (
        df.selectExpr("*", f"{guarded_result_sql(result_sql, upstream)} AS {quoted}")
        .selectExpr(
            "*",
            f"{error_sql(output_col, error_field, upstream)} AS "
            f"{quote_identifier(error_col, max_parts=1)}",
        )
        .drop(*drop_cols)
    )


def _resolve_target(output_table: str | None, function_name: str) -> str:
    if output_table is not None:
        quote_identifier(output_table)
        return output_table
    staging_schema = get_staging_schema()
    if staging_schema is None:
        raise StagingSchemaNotConfiguredError(
            "saving JSON or showing an example needs a table to save the result to once; "
            "pass output_table=, or call dbx_ai_utils.configure(staging_schema='catalog.schema')"
        )
    return staging_table_name(staging_schema, function_name, datetime.now(), secrets.token_hex(3))


def _print_summary(result: DataFrame, function_name: str, error_col: str, target: str) -> None:
    counts = result.selectExpr(
        "count(*) AS total",
        f"count_if({quote_identifier(error_col, max_parts=1)} IS NULL) AS ok",
    ).first()
    total = int(counts["total"]) if counts else 0
    ok = int(counts["ok"]) if counts else 0
    print(f"{format_summary(function_name, total, ok, total - ok)}; saved to {target}")


def _write_json_files(
    result: DataFrame,
    output_col: str,
    source_col: str | None,
    json_dir: str,
    max_json_files: int,
) -> None:
    source_sql = (
        quote_identifier(source_col, max_parts=1)
        if source_col and source_col in result.columns
        else "CAST(NULL AS STRING)"
    )
    rows = (
        result.selectExpr(
            f"{source_sql} AS source",
            f"to_json({quote_identifier(output_col, max_parts=1)}) AS json",
        )
        .orderBy("source")
        .limit(max_json_files + 1)
        .collect()
    )
    if len(rows) > max_json_files:
        raise TooManyJsonFilesError(
            f"more than {max_json_files} rows; raise max_json_files= to write them all "
            "(rows are collected to the driver to write one file each)"
        )
    workspace = WorkspaceClient()
    for index, row in enumerate(rows):
        pretty = json.dumps(json.loads(row["json"] or "null"), indent=2, ensure_ascii=False)
        workspace.files.upload(
            f"{json_dir}/{json_file_name(row['source'], index)}",
            io.BytesIO(pretty.encode("utf-8")),
            overwrite=True,
        )
    print(f"wrote {len(rows)} JSON files to {json_dir}")


def _print_example(
    result: DataFrame, output_col: str, error_col: str, example_max_chars: int
) -> None:
    # Show a successful row when there is one; a failure only when every row failed.
    row = (
        result.selectExpr(
            f"to_json({quote_identifier(output_col, max_parts=1)}) AS json",
            f"{quote_identifier(error_col, max_parts=1)} AS error",
        )
        .orderBy(F.col("error").isNull().desc())
        .first()
    )
    if row is None:
        print(f"example {output_col}: no rows")
        return
    if row["error"] is None:
        example = format_example(row["json"], example_max_chars)
        print(f"example {output_col} (first row):\n{example}")
        return
    print(f"example {output_col} (first row, failed):\nerror: {row['error']}")
    if row["json"] is not None:
        print(format_example(row["json"], example_max_chars))
