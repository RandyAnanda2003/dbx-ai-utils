import pytest

from dbx_ai_utils.config import configure, get_staging_schema


def test_configure_validates_two_parts() -> None:
    configure(staging_schema="c.s")
    assert get_staging_schema() == "c.s"
    with pytest.raises(ValueError):
        configure(staging_schema="c.s.t")
    with pytest.raises(ValueError):
        configure(staging_schema="c")
    configure(staging_schema=None)
    assert get_staging_schema() is None
