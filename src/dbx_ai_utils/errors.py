"""Exceptions raised by dbx_ai_utils, and translation of Spark's errors into them."""

_DOCS_BASE = "https://docs.databricks.com/aws/en/sql/language-manual/functions"
DOC_URLS: dict[str, str] = {
    name: f"{_DOCS_BASE}/{name}" for name in ("ai_parse_document", "ai_extract", "ai_classify")
}
_UNAVAILABLE_MARKERS = ("UNRESOLVED_ROUTINE", "Cannot resolve function", "Undefined function")


class DbxAiUtilsError(Exception):
    pass


class UnsupportedVersionError(DbxAiUtilsError, ValueError):
    pass


class AIFunctionUnavailableError(DbxAiUtilsError):
    pass


class StagingSchemaNotConfiguredError(DbxAiUtilsError):
    pass


class StreamingNotSupportedError(DbxAiUtilsError):
    pass


class TooManyJsonFilesError(DbxAiUtilsError):
    pass


class NoInputFilesError(DbxAiUtilsError):
    pass


class TableExistsError(DbxAiUtilsError):
    pass


def translate_spark_error(exc: Exception, function_name: str) -> Exception:
    """Replace Spark's "function not found" error with one that names the requirements."""
    if not any(marker in str(exc) for marker in _UNAVAILABLE_MARKERS):
        return exc
    error = AIFunctionUnavailableError(
        f"{function_name} is not available on this compute. It needs Databricks Runtime 17.3 "
        "or above (or serverless environment version 3 or above), is not available on "
        "Databricks SQL Classic, and only runs in supported regions. "
        f"See {DOC_URLS.get(function_name, _DOCS_BASE)}"
    )
    error.__cause__ = exc
    return error
