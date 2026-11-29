from collections.abc import Callable

import pytest
from pyspark.sql import SparkSession

from dbx_ai_utils import explode_variant, extract, parse_document, split_errors

from .conftest import FixtureDirs

pytestmark = pytest.mark.integration


def test_split_errors_partitions_chain(
    spark: SparkSession, fixture_dirs: FixtureDirs, unique_table: Callable[[str], str]
) -> None:
    parsed = parse_document(fixture_dirs.mixed, output_table=unique_table("p"), spark=spark)
    extracted = extract(parsed, ["invoice_id"], output_table=unique_table("e"), spark=spark)

    ok, failed = split_errors(extracted)
    assert [row["path"].rsplit("/", 1)[-1] for row in ok.collect()] == ["sample_invoice.pdf"]
    assert [row["path"].rsplit("/", 1)[-1] for row in failed.collect()] == ["not_a_document.pdf"]


def test_split_errors_requires_error_columns(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="_error"):
        split_errors(spark.range(1))


def test_explode_variant_items(spark: SparkSession) -> None:
    df = spark.sql(
        """SELECT 'doc1' AS path, parse_json('{"response":{"items":[1,2,3]}}') AS extracted"""
    )
    rows = explode_variant(df, "extracted", "response.items").collect()
    assert [row["path"] for row in rows] == ["doc1"] * 3
    assert sorted(int(str(row["item"])) for row in rows) == [1, 2, 3]
    assert "extracted" not in rows[0].asDict()


def test_explode_variant_keep_columns_and_alias(spark: SparkSession) -> None:
    df = spark.sql("""SELECT 'doc1' AS path, 'x' AS other, parse_json('{"r":[7]}') AS extracted""")
    result = explode_variant(df, "extracted", "r", alias="value", keep_columns=["path"])
    assert result.columns == ["path", "value"]
