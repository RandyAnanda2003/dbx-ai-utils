import pytest

from dbx_ai_utils._sql import (
    json_literal,
    merge_options,
    options_map_sql,
    quote_identifier,
    sql_string_literal,
)


def test_string_literal_escapes_quote_and_backslash() -> None:
    assert sql_string_literal("it's") == "'it\\'s'"
    assert sql_string_literal("a\\b") == "'a\\\\b'"


def test_string_literal_keeps_unicode_and_newlines() -> None:
    assert sql_string_literal("Laporan\nsemester ✓") == "'Laporan\nsemester ✓'"


def test_quote_identifier_multi_part() -> None:
    assert quote_identifier("cat.sch.tbl") == "`cat`.`sch`.`tbl`"
    assert quote_identifier("we`ird") == "`we``ird`"


@pytest.mark.parametrize("bad", ["", "a..b", "a.b.c.d", " "])
def test_quote_identifier_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        quote_identifier(bad)


def test_quote_identifier_respects_max_parts() -> None:
    assert quote_identifier("c.s", max_parts=2) == "`c`.`s`"
    with pytest.raises(ValueError):
        quote_identifier("c.s.t", max_parts=2)


def test_json_literal_from_dict_and_string() -> None:
    assert json_literal({"k": "it's"}) == '\'{"k": "it\\\'s"}\''
    assert json_literal('["a", "b"]') == '\'["a", "b"]\''
    with pytest.raises(ValueError):
        json_literal("{not json")


def test_options_map_converts_scalars_in_order() -> None:
    assert (
        options_map_sql({"version": "2.1", "enableCitations": True, "n": 3})
        == "map('version', '2.1', 'enableCitations', 'true', 'n', '3')"
    )
    assert options_map_sql(None) is None
    assert options_map_sql({}) is None


@pytest.mark.parametrize("bad", [None, [1], {"a": 1}])
def test_options_rejects_non_scalar_values(bad: object) -> None:
    with pytest.raises(TypeError, match="mode"):
        options_map_sql({"mode": bad})  # type: ignore[dict-item]


def test_merge_options_user_overrides_default() -> None:
    assert merge_options({"version": "2.1"}, {"version": "2.0", "mode": "precision"}) == {
        "version": "2.0",
        "mode": "precision",
    }
    assert merge_options({"version": "2.1"}, None) == {"version": "2.1"}
