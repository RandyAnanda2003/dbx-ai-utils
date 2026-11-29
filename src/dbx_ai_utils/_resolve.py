"""Turning what the caller passed into a DataFrame and a column to work on."""

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession

from dbx_ai_utils._sql import quote_identifier
from dbx_ai_utils.errors import DbxAiUtilsError

ERROR_SUFFIX = "_error"


def get_spark(spark: SparkSession | None) -> SparkSession:
    if spark is not None:
        return spark
    active = SparkSession.getActiveSession()
    if active is None:
        raise DbxAiUtilsError("no active SparkSession; pass spark= explicitly")
    return active


def resolve_data(data: DataFrame | str, spark: SparkSession) -> DataFrame:
    if isinstance(data, str):
        quote_identifier(data)
        return spark.table(data)
    return data


def pick_input_col(df: DataFrame, explicit: str | None, preferred: Sequence[str]) -> str:
    if explicit is not None:
        if explicit not in df.columns:
            raise ValueError(f"input_col {explicit!r} not found; columns are {df.columns}")
        return explicit
    found = next((col for col in preferred if col in df.columns), None)
    if found is None:
        raise ValueError(
            f"no input_col given and none of {list(preferred)} present; "
            f"pass input_col= (columns are {df.columns})"
        )
    return found


def error_columns(df: DataFrame) -> list[str]:
    return [col for col in df.columns if col.endswith(ERROR_SUFFIX)]
