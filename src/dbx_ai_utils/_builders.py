"""SQL text for every AI Function call; shared by the expression layer and the wrappers."""

from collections.abc import Mapping, Sequence
from typing import Literal

from dbx_ai_utils._sql import (
    JsonSpec,
    Options,
    json_literal,
    merge_options,
    options_map_sql,
    quote_identifier,
)
from dbx_ai_utils.errors import UnsupportedVersionError

type ErrorField = Literal["error_status", "error_message"]

# Without an explicit version, ai_extract and ai_classify can fall back to the legacy 1.0
# interface, whose output is not the VARIANT shape the error handling relies on.
PARSE_DEFAULTS: Mapping[str, str] = {"version": "2.0"}
EXTRACT_DEFAULTS: Mapping[str, str] = {"version": "2.1"}
CLASSIFY_DEFAULTS: Mapping[str, str] = {"version": "2.1"}

SKIPPED_MESSAGE = "skipped: upstream error"
NULL_INPUT_MESSAGE = "no result: input was NULL"


def _reject_legacy_version(function_name: str, options: Options) -> None:
    version = options.get("version")
    if version is not None and str(version).startswith("1"):
        raise UnsupportedVersionError(
            f"{function_name} version {version!r} (legacy 1.x) is not supported; "
            "use version 2.0 or later"
        )


def _call_sql(function_name: str, args: Sequence[str], options: Options) -> str:
    options_sql = options_map_sql(options)
    all_args = [*args, options_sql] if options_sql else list(args)
    return f"{function_name}({', '.join(all_args)})"


def parse_document_sql(input_col: str, options: Options | None) -> str:
    merged = merge_options(PARSE_DEFAULTS, options)
    return _call_sql("ai_parse_document", [quote_identifier(input_col)], merged)


def extract_sql(input_col: str, schema: JsonSpec, options: Options | None) -> str:
    merged = merge_options(EXTRACT_DEFAULTS, options)
    _reject_legacy_version("ai_extract", merged)
    return _call_sql("ai_extract", [quote_identifier(input_col), json_literal(schema)], merged)


def classify_sql(input_col: str, labels: JsonSpec, options: Options | None) -> str:
    merged = merge_options(CLASSIFY_DEFAULTS, options)
    _reject_legacy_version("ai_classify", merged)
    return _call_sql("ai_classify", [quote_identifier(input_col), json_literal(labels)], merged)


def _all_null_sql(columns: Sequence[str]) -> str:
    return " AND ".join(f"{quote_identifier(col)} IS NULL" for col in columns)


def guarded_result_sql(result_sql: str, upstream_error_cols: Sequence[str]) -> str:
    if not upstream_error_cols:
        return result_sql
    return f"CASE WHEN {_all_null_sql(upstream_error_cols)} THEN {result_sql} END"


def error_sql(result_col: str, field: ErrorField, upstream_error_cols: Sequence[str]) -> str:
    result = quote_identifier(result_col)
    skipped = (
        f"WHEN NOT ({_all_null_sql(upstream_error_cols)}) THEN '{SKIPPED_MESSAGE}' "
        if upstream_error_cols
        else ""
    )
    return (
        f"CASE {skipped}"
        f"WHEN {result} IS NULL THEN '{NULL_INPUT_MESSAGE}' "
        f"WHEN is_variant_null({result}:{field}) THEN NULL "
        f"ELSE to_json({result}:{field}) END"
    )
