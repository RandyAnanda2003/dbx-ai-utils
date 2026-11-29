import pytest
from pyspark.sql import SparkSession

from dbx_ai_utils._builders import extract_sql, parse_document_sql

from .conftest import FixtureDirs

pytestmark = pytest.mark.integration


def test_connect_can_call_ai_functions(spark: SparkSession, fixture_dirs: FixtureDirs) -> None:
    parsed = (
        spark.read.format("binaryFile")
        .load(fixture_dirs.invoice_only)
        .selectExpr(f"{parse_document_sql('content', None)} AS parsed")
    )
    row = (
        parsed.selectExpr(
            "is_variant_null(parsed:error_status) AS ok",
            "size(CAST(parsed:document.elements AS ARRAY<VARIANT>)) AS n_elements",
            f"{extract_sql('parsed', ['invoice_id', 'total'], None)} AS extracted",
        )
        .selectExpr(
            "ok",
            "n_elements",
            "extracted:response.invoice_id.value::string AS invoice_id",
            "to_json(extracted) AS raw",
        )
        .first()
    )

    assert row is not None
    assert row["ok"] is True
    assert row["n_elements"] > 0
    assert row["invoice_id"] == "INV-001", row["raw"]
