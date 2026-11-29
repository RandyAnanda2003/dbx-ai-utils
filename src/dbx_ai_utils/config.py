"""Per-notebook settings."""

from dbx_ai_utils._sql import quote_identifier

_settings: dict[str, str | None] = {"staging_schema": None}


def configure(*, staging_schema: str | None) -> None:
    """Set the ``catalog.schema`` where results are saved when no ``output_table`` is given.

    Pass ``None`` to clear it.
    """
    if staging_schema is not None:
        if len(staging_schema.split(".")) != 2:
            raise ValueError(f"staging_schema must be 'catalog.schema', got {staging_schema!r}")
        quote_identifier(staging_schema, max_parts=2)
    _settings["staging_schema"] = staging_schema


def get_staging_schema() -> str | None:
    return _settings["staging_schema"]
