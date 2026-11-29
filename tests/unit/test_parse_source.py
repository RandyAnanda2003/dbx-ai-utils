from typing import NoReturn, cast

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from dbx_ai_utils._parse import _read_source
from dbx_ai_utils.errors import NoInputFilesError


class _EagerMissingPathReader:
    """Classic compute resolves the path inside load(), unlike Spark Connect."""

    def format(self, _source: str) -> "_EagerMissingPathReader":
        return self

    def option(self, _key: str, _value: str) -> "_EagerMissingPathReader":
        return self

    def load(self, path: str) -> NoReturn:
        raise AnalysisException(f"[PATH_NOT_FOUND] Path does not exist: {path}. SQLSTATE: 42K03")


class _ClassicSpark:
    read = _EagerMissingPathReader()


def test_eager_path_not_found_becomes_no_input_files_error() -> None:
    missing = "/Volumes/c/s/v/missing"
    with pytest.raises(NoInputFilesError, match=missing):
        _read_source(missing, False, cast(SparkSession, _ClassicSpark()))
