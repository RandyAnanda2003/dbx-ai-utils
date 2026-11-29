import pytest
from pyspark.sql import SparkSession

from dbx_ai_utils import expr

from .conftest import FixtureDirs

pytestmark = pytest.mark.integration


def test_expr_chain_in_select(spark: SparkSession, fixture_dirs: FixtureDirs) -> None:
    labels = ["urgent", "not_urgent"]
    row = (
        spark.read.format("binaryFile")
        .load(fixture_dirs.invoice_only)
        .select(expr.parse_document().alias("parsed"))
        .select(
            "parsed",
            expr.error("parsed", "error_status").alias("parsed_error"),
            expr.extract("parsed", ["invoice_id"]).alias("extracted"),
            expr.classify("parsed", labels).alias("classified"),
        )
        .selectExpr(
            "parsed_error",
            "extracted:response.invoice_id.value::string AS invoice_id",
            "classified:response[0].value::string AS label",
            "CASE WHEN is_variant_null(extracted:error_message) THEN NULL "
            "ELSE to_json(extracted:error_message) END AS extracted_error",
            "CASE WHEN is_variant_null(classified:error_message) THEN NULL "
            "ELSE to_json(classified:error_message) END AS classified_error",
        )
        .first()
    )

    assert row is not None
    assert row["parsed_error"] is None
    assert row["extracted_error"] is None
    assert row["classified_error"] is None
    assert row["invoice_id"] == "INV-001"
    assert row["label"] in labels
