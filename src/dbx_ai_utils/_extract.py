from pyspark.sql import DataFrame, SparkSession

from dbx_ai_utils._builders import extract_sql
from dbx_ai_utils._resolve import get_spark, pick_input_col, resolve_data
from dbx_ai_utils._runner import run_ai_step
from dbx_ai_utils._sql import JsonSpec, Options

_PREFERRED_INPUT = ("parsed",)
_PATH_COL = "path"


def extract(
    data: DataFrame | str,
    schema: JsonSpec,
    *,
    input_col: str | None = None,
    options: Options | None = None,
    output_col: str = "extracted",
    output_table: str | None = None,
    output_json_dir: str | None = None,
    show_example: bool = False,
    write_mode: str = "error",
    max_json_files: int = 1000,
    example_max_chars: int = 4000,
    spark: SparkSession | None = None,
) -> DataFrame:
    """Extract structured fields with ``ai_extract``.

    ``data`` is a DataFrame or a table name. ``input_col`` defaults to ``parsed`` (the
    output of ``parse_document``); pass it for a text column. ``schema`` is a JSON schema
    as a dict, a list of field names, or a JSON string. ``options`` go to ``ai_extract``
    unchanged; ``version`` defaults to ``"2.1"`` and legacy ``1.x`` is rejected.

    Rows that already failed an earlier step are not sent to the AI Function; their
    ``<output_col>_error`` is ``"skipped: upstream error"``.

    Docs: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_extract
    Checked against docs: 2026-11-29.
    """
    session = get_spark(spark)
    df = resolve_data(data, session)
    column = pick_input_col(df, input_col, _PREFERRED_INPUT)
    return run_ai_step(
        df,
        function_name="ai_extract",
        result_sql=extract_sql(column, schema, options),
        error_field="error_message",
        output_col=output_col,
        output_table=output_table,
        output_json_dir=output_json_dir,
        show_example=show_example,
        write_mode=write_mode,
        source_col=_PATH_COL if _PATH_COL in df.columns else None,
        drop_cols=(),
        max_json_files=max_json_files,
        example_max_chars=example_max_chars,
        spark=session,
    )
