from collections.abc import Callable

import pytest

from dbx_ai_utils._builders import (
    classify_sql,
    error_sql,
    extract_sql,
    guarded_result_sql,
    parse_document_sql,
)
from dbx_ai_utils.errors import UnsupportedVersionError


def test_parse_document_sql_pins_default_version() -> None:
    assert (
        parse_document_sql("content", None) == "ai_parse_document(`content`, map('version', '2.0'))"
    )


def test_parse_document_sql_passes_options_through() -> None:
    assert parse_document_sql("content", {"pageRange": "1-3"}) == (
        "ai_parse_document(`content`, map('version', '2.0', 'pageRange', '1-3'))"
    )


def test_extract_sql_with_schema_and_user_options() -> None:
    assert extract_sql("parsed", {"invoice_id": {"type": "string"}}, {"mode": "precision"}) == (
        'ai_extract(`parsed`, \'{"invoice_id": {"type": "string"}}\', '
        "map('version', '2.1', 'mode', 'precision'))"
    )


def test_classify_sql_labels_list() -> None:
    assert classify_sql("text", ["urgent", "not_urgent"], None) == (
        "ai_classify(`text`, '[\"urgent\", \"not_urgent\"]', map('version', '2.1'))"
    )


def test_classify_sql_labels_with_descriptions() -> None:
    assert classify_sql("text", {"urgent": "needs it's fast"}, None) == (
        "ai_classify(`text`, '{\"urgent\": \"needs it\\'s fast\"}', map('version', '2.1'))"
    )


@pytest.mark.parametrize(
    ("builder", "arg"),
    [(extract_sql, ["a"]), (classify_sql, ["a", "b"])],
)
@pytest.mark.parametrize("version", ["1.0", "1", 1])
def test_legacy_version_rejected(
    builder: Callable[..., str], arg: list[str], version: str | int
) -> None:
    with pytest.raises(UnsupportedVersionError):
        builder("x", arg, {"version": version})


def test_guarded_result_sql() -> None:
    assert guarded_result_sql("F(x)", []) == "F(x)"
    assert (
        guarded_result_sql("F(x)", ["parsed_error"])
        == "CASE WHEN `parsed_error` IS NULL THEN F(x) END"
    )


def test_guarded_result_sql_multiple_upstream() -> None:
    assert guarded_result_sql("F(x)", ["parsed_error", "extracted_error"]) == (
        "CASE WHEN `parsed_error` IS NULL AND `extracted_error` IS NULL THEN F(x) END"
    )


def test_error_sql_without_upstream() -> None:
    assert error_sql("parsed", "error_status", []) == (
        "CASE WHEN `parsed` IS NULL THEN 'no result: input was NULL' "
        "WHEN is_variant_null(`parsed`:error_status) THEN NULL "
        "ELSE to_json(`parsed`:error_status) END"
    )


def test_error_sql_with_upstream() -> None:
    assert error_sql("extracted", "error_message", ["parsed_error"]) == (
        "CASE WHEN NOT (`parsed_error` IS NULL) THEN 'skipped: upstream error' "
        "WHEN `extracted` IS NULL THEN 'no result: input was NULL' "
        "WHEN is_variant_null(`extracted`:error_message) THEN NULL "
        "ELSE to_json(`extracted`:error_message) END"
    )
