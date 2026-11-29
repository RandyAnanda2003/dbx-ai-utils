import re
from collections.abc import Callable

import pytest
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from dbx_ai_utils import parse_document
from dbx_ai_utils.errors import NoInputFilesError

from .conftest import FixtureDirs

pytestmark = pytest.mark.integration


def test_parse_document_happy_path(
    spark: SparkSession,
    workspace: WorkspaceClient,
    fixture_dirs: FixtureDirs,
    unique_table: Callable[[str], str],
    scratch_dir: str,
) -> None:
    result = parse_document(
        fixture_dirs.invoice_only,
        output_table=unique_table("parsed"),
        output_json_dir=scratch_dir,
        spark=spark,
    )

    rows = result.select("path", "parsed_error").collect()
    assert len(rows) == 1
    assert rows[0]["parsed_error"] is None
    assert "content" not in result.columns
    names = [entry.name or "" for entry in workspace.files.list_directory_contents(scratch_dir)]
    assert len(names) == 1
    assert re.fullmatch(r"sample_invoice_[0-9a-f]{8}\.json", names[0])


def test_parse_document_marks_invalid_file(
    spark: SparkSession, fixture_dirs: FixtureDirs, unique_table: Callable[[str], str]
) -> None:
    result = parse_document(fixture_dirs.mixed, output_table=unique_table("mixed"), spark=spark)

    errors = {row["path"].rsplit("/", 1)[-1]: row["parsed_error"] for row in result.collect()}
    assert set(errors) == {"sample_invoice.pdf", "not_a_document.pdf"}
    assert errors["sample_invoice.pdf"] is None
    assert errors["not_a_document.pdf"] is not None


def test_parse_document_empty_folder_raises(spark: SparkSession, fixture_dirs: FixtureDirs) -> None:
    with pytest.raises(NoInputFilesError, match=fixture_dirs.empty):
        parse_document(fixture_dirs.empty, spark=spark)


def test_parse_document_missing_path_raises(spark: SparkSession, fixture_dirs: FixtureDirs) -> None:
    missing = f"{fixture_dirs.scratch}/does_not_exist"
    with pytest.raises(NoInputFilesError, match=missing):
        parse_document(missing, spark=spark)


def test_show_example_prints_error_when_all_failed(
    spark: SparkSession,
    fixture_dirs: FixtureDirs,
    unique_table: Callable[[str], str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    parse_document(
        fixture_dirs.bad_only,
        output_table=unique_table("bad"),
        show_example=True,
        spark=spark,
    )
    printed = capsys.readouterr().out
    assert "1 rows, 0 ok, 1 failed" in printed
    assert "example parsed (first row, failed)" in printed
    assert "error: " in printed
    assert "Unsupported file format" in printed


def test_show_example_prefers_successful_row(
    spark: SparkSession,
    fixture_dirs: FixtureDirs,
    unique_table: Callable[[str], str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    parse_document(
        fixture_dirs.mixed,
        output_table=unique_table("mixed_example"),
        show_example=True,
        spark=spark,
    )
    printed = capsys.readouterr().out
    assert "2 rows, 1 ok, 1 failed" in printed
    assert "example parsed (first row):" in printed
    assert "error: " not in printed


def test_parse_runs_ai_once_in_plan(
    spark: SparkSession, fixture_dirs: FixtureDirs, capsys: pytest.CaptureFixture[str]
) -> None:
    result = parse_document(fixture_dirs.invoice_only, spark=spark)
    capsys.readouterr()
    result.explain()
    # The Photon section after the physical plan repeats the node, so count before it.
    physical_plan = capsys.readouterr().out.split("== Photon Explanation ==")[0]
    assert physical_plan.count("AIRemoteFunction(") == 1
    assert "ai_parse_document" in physical_plan


def test_parse_document_rejects_dataframe_without_content(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="content"):
        parse_document(spark.range(1), spark=spark)
