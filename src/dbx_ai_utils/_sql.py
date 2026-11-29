"""The only place user-supplied strings are turned into SQL text."""

import json
from collections.abc import Mapping, Sequence

type OptionValue = str | bool | int | float
type Options = Mapping[str, OptionValue]
type JsonSpec = Mapping[str, object] | Sequence[object] | str


def sql_string_literal(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def quote_identifier(name: str, *, max_parts: int = 3) -> str:
    parts = name.split(".")
    if len(parts) > max_parts:
        raise ValueError(f"{name!r} has more than {max_parts} dot-separated parts")
    if any(not part.strip() for part in parts):
        raise ValueError(f"{name!r} is not a valid identifier")
    return ".".join(f"`{part.replace('`', '``')}`" for part in parts)


def json_literal(value: JsonSpec) -> str:
    if isinstance(value, str):
        try:
            json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError(f"not valid JSON: {exc}") from exc
        return sql_string_literal(value)
    return sql_string_literal(json.dumps(value, ensure_ascii=False))


def _option_value_text(key: str, value: object) -> str:
    # bool is a subclass of int, so it must be matched first.
    match value:
        case bool():
            return "true" if value else "false"
        case int() | float() | str():
            return str(value)
        case _:
            raise TypeError(
                f"option {key!r} must be a str, bool, int or float, got {type(value).__name__}"
            )


def options_map_sql(options: Options | None) -> str | None:
    if not options:
        return None
    args = ", ".join(
        f"{sql_string_literal(key)}, {sql_string_literal(_option_value_text(key, value))}"
        for key, value in options.items()
    )
    return f"map({args})"


def merge_options(defaults: Mapping[str, str], user: Options | None) -> dict[str, OptionValue]:
    return {**defaults, **(user or {})}
