"""Side-effect-free AI Function expressions.

Each function returns a ``Column`` and runs nothing, so it is safe inside Lakeflow / DLT
table definitions and on streaming DataFrames. The wrappers in ``dbx_ai_utils`` add
input handling, error columns and saving on top of these.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F

from dbx_ai_utils._builders import (
    ErrorField,
    classify_sql,
    error_sql,
    extract_sql,
    parse_document_sql,
)
from dbx_ai_utils._sql import JsonSpec, Options


def parse_document(input_col: str = "content", options: Options | None = None) -> Column:
    """``ai_parse_document`` over a BINARY column.

    Docs: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_parse_document
    Checked against docs: 2026-11-29.
    """
    return F.expr(parse_document_sql(input_col, options))


def extract(input_col: str, schema: JsonSpec, options: Options | None = None) -> Column:
    """``ai_extract`` over a STRING or ``ai_parse_document`` VARIANT column.

    Docs: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_extract
    Checked against docs: 2026-11-29.
    """
    return F.expr(extract_sql(input_col, schema, options))


def classify(input_col: str, labels: JsonSpec, options: Options | None = None) -> Column:
    """``ai_classify`` over a STRING or AI Function VARIANT column.

    Docs: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_classify
    Checked against docs: 2026-11-29.
    """
    return F.expr(classify_sql(input_col, labels, options))


def error(result_col: str, field: ErrorField) -> Column:
    """The error text inside an AI Function result, or NULL when the call succeeded."""
    return F.expr(error_sql(result_col, field, []))
