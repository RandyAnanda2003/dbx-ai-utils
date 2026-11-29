import pytest

from dbx_ai_utils.helpers import variant_path_sql


def test_variant_path_sql_valid() -> None:
    assert variant_path_sql("extracted", "response.items") == "`extracted`:response.items"
    assert variant_path_sql("x", "a") == "`x`:a"


@pytest.mark.parametrize("bad", ["a;drop", "a..b", "", "1a", "a.b c"])
def test_variant_path_sql_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        variant_path_sql("extracted", bad)
