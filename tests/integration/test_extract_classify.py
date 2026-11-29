import re
from collections.abc import Callable

import pytest
from databricks.sdk import WorkspaceClient
from pyspark.sql import DataFrame, SparkSession

from dbx_ai_utils import classify, extract, parse_document
from dbx_ai_utils._builders import SKIPPED_MESSAGE

from .conftest import FixtureDirs

pytestmark = pytest.mark.integration

SCHEMA = {"invoice_id": {"type": "string"}, "total": {"type": "number"}}
LABELS = {"urgent": "needs fast action", "not_urgent": "routine, no time pressure"}


def _by_file(df: DataFrame, *columns: str) -> dict[str, dict[str, object]]:
    rows = df.selectExpr("path", *columns).collect()
    return {row["path"].rsplit("/", 1)[-1]: row.asDict() for row in rows}


def test_parse_extract_classify_chain(
    spark: SparkSession, fixture_dirs: FixtureDirs, unique_table: Callable[[str], str]
) -> None:
    parsed = parse_document(fixture_dirs.mixed, output_table=unique_table("p"), spark=spark)
    extracted = extract(parsed, SCHEMA, output_table=unique_table("e"), spark=spark)
    classified = classify(extracted, LABELS, output_table=unique_table("c"), spark=spark)

    rows = _by_file(
        classified,
        "parsed_error",
        "extracted_error",
        "classified_error",
        "extracted:response.invoice_id.value::string AS invoice_id",
        "classified:response[0].value::string AS label",
    )
    good, bad = rows["sample_invoice.pdf"], rows["not_a_document.pdf"]
    assert good["extracted_error"] is None
    assert good["classified_error"] is None
    assert good["invoice_id"] == "INV-001"
    assert good["label"] == "urgent"
    assert bad["parsed_error"] is not None
    assert bad["extracted_error"] == SKIPPED_MESSAGE
    assert bad["classified_error"] == SKIPPED_MESSAGE


def test_extract_classify_sinks(
    spark: SparkSession,
    workspace: WorkspaceClient,
    fixture_dirs: FixtureDirs,
    unique_table: Callable[[str], str],
    scratch_dir: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parsed = parse_document(fixture_dirs.invoice_only, output_table=unique_table("p"), spark=spark)
    extract_table, classify_table = unique_table("e"), unique_table("c")
    extracted = extract(
        parsed,
        SCHEMA,
        output_table=extract_table,
        output_json_dir=f"{scratch_dir}/extracted",
        show_example=True,
        spark=spark,
    )
    classify(
        extracted,
        LABELS,
        output_table=classify_table,
        output_json_dir=f"{scratch_dir}/classified",
        show_example=True,
        spark=spark,
    )

    assert spark.catalog.tableExists(extract_table)
    assert spark.catalog.tableExists(classify_table)
    for sub in ("extracted", "classified"):
        names = [
            e.name or "" for e in workspace.files.list_directory_contents(f"{scratch_dir}/{sub}")
        ]
        assert len(names) == 1
        assert re.fullmatch(r"sample_invoice_[0-9a-f]{8}\.json", names[0])
    printed = capsys.readouterr().out
    assert '"invoice_id"' in printed
    assert '"value"' in printed


def test_extract_from_table_name(
    spark: SparkSession, fixture_dirs: FixtureDirs, unique_table: Callable[[str], str]
) -> None:
    parsed_table = unique_table("p")
    parse_document(fixture_dirs.invoice_only, output_table=parsed_table, spark=spark)
    row = (
        extract(parsed_table, ["invoice_id"], spark=spark)
        .selectExpr("extracted_error", "extracted:response.invoice_id.value::string AS v")
        .first()
    )
    assert row is not None
    assert row["extracted_error"] is None
    assert row["v"] == "INV-001"


def test_extract_on_text_column(spark: SparkSession) -> None:
    text = spark.createDataFrame([("Invoice INV-777 from Acme, total 9.99 USD",)], ["body"])
    row = (
        extract(text, ["invoice_id"], input_col="body", spark=spark)
        .selectExpr("extracted_error", "extracted:response.invoice_id.value::string AS v")
        .first()
    )
    assert row is not None
    assert row["extracted_error"] is None
    assert row["v"] == "INV-777"


def test_extract_requires_input_col_when_no_parsed(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="body"):
        extract(spark.createDataFrame([("x",)], ["body"]), ["a"], spark=spark)


def test_classify_requires_input_col_when_no_parsed(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="body"):
        classify(spark.createDataFrame([("x",)], ["body"]), ["a", "b"], spark=spark)
