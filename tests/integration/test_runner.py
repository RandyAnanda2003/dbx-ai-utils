import json
import re
from collections.abc import Callable, Iterator

import pytest
from databricks.sdk import WorkspaceClient
from pyspark.sql import DataFrame, SparkSession

from dbx_ai_utils._runner import run_ai_step
from dbx_ai_utils.config import configure
from dbx_ai_utils.errors import (
    StagingSchemaNotConfiguredError,
    StreamingNotSupportedError,
    TableExistsError,
    TooManyJsonFilesError,
)

pytestmark = pytest.mark.integration

# Free and nondeterministic: any recomputation would produce different ids.
UUID_RESULT_SQL = "parse_json(to_json(named_struct('id', uuid(), 'note', 'x')))"


def _source(spark: SparkSession, rows: int = 3) -> DataFrame:
    return spark.range(rows).selectExpr("concat('/Volumes/c/s/v/doc', id, '.pdf') AS path")


def _run(spark: SparkSession, df: DataFrame, **kwargs: object) -> DataFrame:
    params: dict[str, object] = {
        "function_name": "ai_test",
        "result_sql": UUID_RESULT_SQL,
        "error_field": "error_message",
        "output_col": "result",
        "output_table": None,
        "output_json_dir": None,
        "show_example": False,
        "write_mode": "error",
        "source_col": "path",
        "drop_cols": (),
        "max_json_files": 1000,
        "example_max_chars": 4000,
        "spark": spark,
    }
    params.update(kwargs)
    return run_ai_step(df, **params)  # type: ignore[arg-type]


def _ids(df: DataFrame) -> set[str]:
    return {row["id"] for row in df.selectExpr("result:id::string AS id").collect()}


@pytest.fixture
def no_staging() -> Iterator[None]:
    configure(staging_schema=None)
    yield
    configure(staging_schema=None)


def test_sinks_read_one_materialization(
    spark: SparkSession,
    workspace: WorkspaceClient,
    unique_table: Callable[[str], str],
    scratch_dir: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    table = unique_table("runner")
    result = _run(
        spark,
        _source(spark),
        output_table=table,
        output_json_dir=scratch_dir,
        show_example=True,
    )

    table_ids = _ids(spark.table(table))
    assert len(table_ids) == 3
    assert _ids(result) == table_ids

    files = sorted(
        entry.path
        for entry in workspace.files.list_directory_contents(scratch_dir)
        if entry.path is not None
    )
    assert len(files) == 3
    file_ids = set()
    for path in files:
        contents = workspace.files.download(path).contents
        assert contents is not None
        file_ids.add(json.loads(contents.read())["id"])
    assert file_ids == table_ids

    printed = capsys.readouterr().out
    assert any(found in table_ids for found in re.findall(r'"id": "([^"]+)"', printed))
    assert "ai_test: 3 rows, 3 ok, 0 failed" in printed


def test_no_sinks_returns_lazy_dataframe(
    spark: SparkSession, capsys: pytest.CaptureFixture[str]
) -> None:
    result = _run(spark, _source(spark))
    assert {"path", "result", "result_error"} <= set(result.columns)
    capsys.readouterr()
    result.explain()
    # Still the computation itself, not a scan of a saved table.
    assert "uuid" in capsys.readouterr().out.lower()


def test_existing_table_rejected_before_compute(
    spark: SparkSession, unique_table: Callable[[str], str]
) -> None:
    table = unique_table("existing")
    spark.range(1).write.saveAsTable(table)
    with pytest.raises(TableExistsError):
        _run(spark, _source(spark), output_table=table)
    assert spark.table(table).count() == 1


def test_overwrite_replaces_existing_table(
    spark: SparkSession, unique_table: Callable[[str], str]
) -> None:
    table = unique_table("overwrite")
    spark.range(1).write.saveAsTable(table)
    _run(spark, _source(spark), output_table=table, write_mode="overwrite")
    assert spark.table(table).count() == 3


def test_staging_used_when_no_output_table(
    spark: SparkSession,
    it_schema: str,
    no_staging: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(StagingSchemaNotConfiguredError):
        _run(spark, _source(spark), show_example=True)

    configure(staging_schema=it_schema)
    _run(spark, _source(spark), show_example=True)
    match = re.search(
        rf"saved to ({re.escape(it_schema)}\.dbx_ai_utils_ai_test_\w+)", capsys.readouterr().out
    )
    assert match is not None
    staging_table = match.group(1)
    try:
        assert spark.table(staging_table).count() == 3
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {staging_table}")


def test_too_many_json_files(
    spark: SparkSession, unique_table: Callable[[str], str], scratch_dir: str
) -> None:
    with pytest.raises(TooManyJsonFilesError, match="max_json_files"):
        _run(
            spark,
            _source(spark),
            output_table=unique_table("toomany"),
            output_json_dir=scratch_dir,
            max_json_files=2,
        )


def test_existing_output_col_rejected(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="result"):
        _run(spark, _source(spark).selectExpr("path", "1 AS result"))


def test_streaming_rejected(spark: SparkSession, unique_table: Callable[[str], str]) -> None:
    table = unique_table("stream_src")
    spark.range(1).selectExpr("'p' AS path").write.saveAsTable(table)
    with pytest.raises(StreamingNotSupportedError, match=r"dbx_ai_utils\.expr"):
        _run(spark, spark.readStream.table(table))
