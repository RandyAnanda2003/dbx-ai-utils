import re
from datetime import datetime

import pytest

from dbx_ai_utils._output import (
    format_example,
    format_summary,
    json_file_name,
    spark_write_mode,
    staging_table_name,
    validate_volume_dir,
)


def test_staging_table_name() -> None:
    assert (
        staging_table_name("c.s", "extract", datetime(2026, 11, 29, 8, 5, 3), "a1b2c3")
        == "c.s.dbx_ai_utils_extract_20261129_080503_a1b2c3"
    )


def test_json_file_name_unique_for_same_basename() -> None:
    a = json_file_name("/Volumes/c/s/v/a/report.pdf", 0)
    b = json_file_name("/Volumes/c/s/v/b/report.pdf", 0)
    assert a != b
    assert re.fullmatch(r"report_[0-9a-f]{8}\.json", a)
    assert re.fullmatch(r"report_[0-9a-f]{8}\.json", b)


def test_json_file_name_is_stable_across_runs() -> None:
    # Same source -> same file, whatever position the row had, so a rerun overwrites it.
    assert json_file_name("/Volumes/c/s/v/a/report.pdf", 0) == json_file_name(
        "/Volumes/c/s/v/a/report.pdf", 7
    )


def test_json_file_name_sanitizes_and_handles_missing_source() -> None:
    assert re.fullmatch(
        r"Laporan_Smt_1__final__[0-9a-f]{8}\.json",
        json_file_name("dbfs:/x/Laporan Smt 1 (final).pdf", 2),
    )
    assert json_file_name(None, 3) == "row_00003.json"


def test_spark_write_mode() -> None:
    assert spark_write_mode("error") == "error"
    assert spark_write_mode("overwrite") == "overwrite"


@pytest.mark.parametrize("bad", ["append", "errorifexists", "ignore", ""])
def test_spark_write_mode_rejects(bad: str) -> None:
    # append would hand back (and re-bill downstream) every row already in the table.
    with pytest.raises(ValueError, match="'error', 'overwrite'"):
        spark_write_mode(bad)


def test_validate_volume_dir_strips_trailing_slash() -> None:
    assert validate_volume_dir("/Volumes/c/s/v/out/") == "/Volumes/c/s/v/out"


@pytest.mark.parametrize("bad", ["/tmp/x", "/Volumes/c/s", "Volumes/c/s/v", "/Volumes//s/v"])
def test_validate_volume_dir_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        validate_volume_dir(bad)


def test_format_example_pretty_prints() -> None:
    assert format_example('{"a":[1,"é"]}', max_chars=1000) == '{\n  "a": [\n    1,\n    "é"\n  ]\n}'


def test_format_example_truncates() -> None:
    out = format_example('{"a": "' + "x" * 50 + '"}', max_chars=20)
    assert out.startswith('{\n  "a": "xxxxxxxx')
    assert out.endswith("…(truncated, 63 chars total)")


def test_format_summary() -> None:
    assert format_summary("ai_extract", 3, 2, 1) == "ai_extract: 3 rows, 2 ok, 1 failed"
