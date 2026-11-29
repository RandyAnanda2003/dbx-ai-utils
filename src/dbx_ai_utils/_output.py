"""Naming and formatting for what the wrappers save and print."""

import hashlib
import json
import re
from datetime import datetime
from pathlib import PurePosixPath

_UNSAFE_FILE_CHARS = re.compile(r"[^A-Za-z0-9._-]")
_VOLUME_PREFIX = "/Volumes/"
# Spark Connect accepts "error" but rejects its synonym "errorifexists".
_SPARK_WRITE_MODES = {"error": "error", "overwrite": "overwrite"}


def staging_table_name(staging_schema: str, function_name: str, now: datetime, token: str) -> str:
    return f"{staging_schema}.dbx_ai_utils_{function_name}_{now:%Y%m%d_%H%M%S}_{token}"


def json_file_name(source: str | None, index: int) -> str:
    # A hash of the full path keeps same-named files from different folders apart and gives
    # a source the same file name on every run, so a rerun overwrites instead of duplicating.
    if source is None:
        return f"row_{index:05d}.json"
    stem = _UNSAFE_FILE_CHARS.sub("_", PurePosixPath(source.rsplit(":", 1)[-1]).stem)
    digest = hashlib.sha1(source.encode("utf-8")).hexdigest()[:8]
    return f"{stem}_{digest}.json"


def spark_write_mode(write_mode: str) -> str:
    # No "append": the wrapper returns the saved table, so appending would hand back (and
    # re-bill in the next step) every row from earlier runs.
    if write_mode not in _SPARK_WRITE_MODES:
        raise ValueError(f"write_mode must be 'error', 'overwrite', got {write_mode!r}")
    return _SPARK_WRITE_MODES[write_mode]


def validate_volume_dir(path: str) -> str:
    stripped = path.rstrip("/")
    segments = stripped.removeprefix(_VOLUME_PREFIX).split("/")
    if not path.startswith(_VOLUME_PREFIX) or len(segments) < 3 or not all(segments):
        raise ValueError(
            f"output_json_dir must be a Unity Catalog volume path like "
            f"/Volumes/<catalog>/<schema>/<volume>/..., got {path!r}"
        )
    return stripped


def format_example(json_text: str | None, max_chars: int) -> str:
    pretty = json.dumps(json.loads(json_text or "null"), indent=2, ensure_ascii=False)
    if len(pretty) <= max_chars:
        return pretty
    return f"{pretty[:max_chars]}\n…(truncated, {len(pretty)} chars total)"


def format_summary(function_name: str, total: int, ok: int, failed: int) -> str:
    return f"{function_name}: {total} rows, {ok} ok, {failed} failed"
