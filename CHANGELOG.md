# Changelog

## 0.1.0 — 2026-11-29

First release.

### Added

- `parse_document`, `extract`, `classify`: one-call wrappers around `ai_parse_document`,
  `ai_extract` and `ai_classify`. Options are passed through unchanged; versions are pinned
  to `2.0` / `2.1` / `2.1` unless you pass one, and legacy `1.x` is rejected.
- Per-step error columns (`<output_col>_error`). Rows that failed an earlier step are not
  sent to later AI Functions and are marked `skipped: upstream error`.
- Run-once execution: saving (`output_table`, `output_json_dir`) or `show_example=True`
  materializes the result to one Delta table and reads everything from it.
- `configure(staging_schema=...)` for auto-named result tables.
- `write_mode` (`"error"` by default; `"overwrite"` replaces table and schema).
- `explode_variant` and `split_errors` helpers.
- `dbx_ai_utils.expr`: side-effect-free `Column` expressions for Lakeflow / DLT and streaming.
- Clear errors when an AI Function is unavailable on the current compute.
- Example notebooks in `examples/`.

### Known limitations

- Requires Python 3.12 (Databricks Runtime 17.3+ / serverless environment 3+). Serverless
  environment 2 (Python 3.11) cannot install the package.
- JSON files are written from the driver, at most `max_json_files` (default 1000) per call.
- `ai_extract` output can differ between runs on identical input.
