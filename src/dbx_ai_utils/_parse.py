from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession

from dbx_ai_utils._builders import parse_document_sql
from dbx_ai_utils._resolve import get_spark
from dbx_ai_utils._runner import run_ai_step
from dbx_ai_utils._sql import Options
from dbx_ai_utils.errors import NoInputFilesError

_CONTENT_COL = "content"
_PATH_COL = "path"


def parse_document(
    source: str | DataFrame,
    *,
    options: Options | None = None,
    output_col: str = "parsed",
    recursive: bool = False,
    output_table: str | None = None,
    output_json_dir: str | None = None,
    show_example: bool = False,
    write_mode: str = "error",
    max_json_files: int = 1000,
    example_max_chars: int = 4000,
    spark: SparkSession | None = None,
) -> DataFrame:
    """Parse documents (PDF, images, Office files) with ``ai_parse_document``.

    ``source`` is a file, folder or glob in a Unity Catalog volume, or a DataFrame read
    with the ``binaryFile`` format (it must have a ``content`` column). The result keeps
    every input column except ``content``, plus ``<output_col>`` (VARIANT) and
    ``<output_col>_error`` (NULL when parsing succeeded).

    ``options`` go to ``ai_parse_document`` unchanged; ``version`` defaults to ``"2.0"``.
    Saving to ``output_table`` / ``output_json_dir`` or ``show_example=True`` runs the
    function once and returns a DataFrame over the saved table; otherwise nothing runs
    until you act on the returned DataFrame.

    Docs: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_parse_document
    Checked against docs: 2026-11-29.
    """
    session = get_spark(spark)
    df = _read_source(source, recursive, session)
    return run_ai_step(
        df,
        function_name="ai_parse_document",
        result_sql=parse_document_sql(_CONTENT_COL, options),
        error_field="error_status",
        output_col=output_col,
        output_table=output_table,
        output_json_dir=output_json_dir,
        show_example=show_example,
        write_mode=write_mode,
        source_col=_PATH_COL if _PATH_COL in df.columns else None,
        drop_cols=(_CONTENT_COL,),
        max_json_files=max_json_files,
        example_max_chars=example_max_chars,
        spark=session,
    )


def _read_source(source: str | DataFrame, recursive: bool, spark: SparkSession) -> DataFrame:
    if not isinstance(source, str):
        if _CONTENT_COL not in source.columns:
            raise ValueError(
                f"source DataFrame needs a binary {_CONTENT_COL!r} column "
                f"(read it with spark.read.format('binaryFile')); columns are {source.columns}"
            )
        return source
    # Classic compute raises PATH_NOT_FOUND from load(); Spark Connect only at count().
    try:
        df = (
            spark.read.format("binaryFile")
            .option("recursiveFileLookup", str(recursive).lower())
            .load(source)
        )
        is_empty = df.limit(1).count() == 0
    except AnalysisException as exc:
        if "PATH_NOT_FOUND" not in str(exc):
            raise
        raise NoInputFilesError(f"no files found at {source}") from exc
    if is_empty:
        raise NoInputFilesError(f"no files found at {source}")
    return df
