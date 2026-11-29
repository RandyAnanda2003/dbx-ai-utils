# dbx-ai-utils

Thin Python wrappers around [Databricks AI Functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions).
One call parses, extracts or classifies; under the hood it is always the official SQL
function (`ai_parse_document`, `ai_extract`, `ai_classify`), so behaviour, options and
output match the Databricks documentation.

```python
from dbx_ai_utils import parse_document, extract, classify, split_errors

parsed = parse_document("/Volumes/main/docs/invoices/", output_table="main.docs.parsed")
extracted = extract(
    parsed,
    schema={"invoice_id": {"type": "string"}, "total": {"type": "number"}},
    output_table="main.docs.extracted",
    show_example=True,
)
ok, failed = split_errors(extracted)
```

## Install

In a Databricks notebook:

```python
%pip install git+https://github.com/RandyAnanda2003/dbx-ai-utils.git@v0.1.0
dbutils.library.restartPython()
```

The package has no dependencies of its own: `pyspark` and `databricks-sdk` come from the
Databricks Runtime, and installing them from PyPI would replace the runtime's copies.

## Requirements

- Databricks Runtime 17.3 or above, or serverless environment version 3 or above
  (Python 3.12). Serverless environment 2 runs Python 3.11 and `pip` will refuse to
  install the package there: pick the version in the notebook's **Environment** side
  panel, or set `environment_version` in a job's environment spec.
- Not available on Databricks SQL Classic.
- Only in regions where AI Functions are available (see the
  [AI Functions overview](https://docs.databricks.com/aws/en/large-language-models/ai-functions)).
- Calls are billed under the `AI_FUNCTIONS` product.

## The functions

| Function | Wraps | Input column default | Output columns |
|---|---|---|---|
| `parse_document(source, ...)` | [`ai_parse_document`](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_parse_document) | `content` (binary) | `parsed`, `parsed_error` |
| `extract(data, schema, ...)` | [`ai_extract`](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_extract) | `parsed`, or `input_col=` | `extracted`, `extracted_error` |
| `classify(data, labels, ...)` | [`ai_classify`](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_classify) | `parsed`, or `input_col=` | `classified`, `classified_error` |

- `source` is a file, folder or glob in a Unity Catalog volume (or a `binaryFile`
  DataFrame); `data` is a DataFrame or a table name.
- `options` are passed to the SQL function unchanged, so any option in the official docs
  works (`mode`, `instructions`, `enableCitations`, `enableConfidenceScores`,
  `pageRange`, ...). Booleans and numbers are converted to the strings the functions expect.
- `version` is pinned unless you pass one: `2.0` for `ai_parse_document`, `2.1` for
  `ai_extract` and `ai_classify`. Without a pin these functions can fall back to the
  legacy `1.0` interface, which this package rejects.
- In `ai_classify` 2.1 each `response` entry is an object: read the label with
  `classified:response[0].value`.

### Saving and printing: the AI Function runs once

Spark DataFrames are lazy, and every action re-runs the AI Function. So when you pass
`output_table=`, `output_json_dir=` or `show_example=True`, the wrapper writes the result
to a Delta table **once**, then writes the JSON files, prints the example and counts rows
from that table, and returns a DataFrame over it. Everything you see comes from the same
run, and you pay once.

Without any of those, nothing runs: you get a lazy DataFrame.

If you want JSON files or an example but no named table, set a staging schema once per
notebook and the result is saved to an auto-named table there:

```python
import dbx_ai_utils

dbx_ai_utils.configure(staging_schema="main.scratch")
```

- `output_json_dir` must be a volume path (`/Volumes/<catalog>/<schema>/<volume>/...`).
  One pretty-printed file per row, named `<source file name>_<8-char hash of its full
  path>.json`. The same source gets the same name on every run, so a rerun overwrites its
  file; files whose sources are gone are not deleted. Rows are collected to the driver, so
  at most `max_json_files` (default 1000) are written.
- `show_example=True` prints one row, a successful one when there is any (otherwise the
  failure and its error), truncated at `example_max_chars` (default
  4000); a parsed document is often larger than 100 KB.

### write_mode

`write_mode="error"` (the default) refuses to replace an existing table, and it checks
before calling the AI Function. Re-running a notebook? Pass `write_mode="overwrite"`,
which replaces the table and its schema like `CREATE OR REPLACE TABLE`. There is no
`"append"`: the wrapper returns the saved table, so appending would hand back (and re-bill
in the next step) every row from earlier runs.

### Errors never disappear

- Every step adds `<output_col>_error`: `NULL` when the call succeeded, otherwise the
  error the AI Function returned.
- A later step does not call the AI Function for a row that already failed. That row gets
  `"skipped: upstream error"`, and the earlier error column keeps the original error.
- `split_errors(df)` returns `(ok, failed)` using every `*_error` column. A column of your
  own whose name ends in `_error` counts as one too.
- Nothing is filtered out automatically.

### Exploding arrays

```python
from dbx_ai_utils import explode_variant

items = explode_variant(extracted, column="extracted", path="response.line_items")
```

One row per array element, in an `item` VARIANT column. Rows whose array is missing or
empty produce no rows.

## Lakeflow / DLT and streaming: `dbx_ai_utils.expr`

The wrappers save tables and print, which pipelines and streaming DataFrames cannot do,
so they reject streaming input. Use the expression layer instead: each function returns a
`Column` and runs nothing.

```python
from dbx_ai_utils import expr

df.select(
    expr.parse_document("content").alias("parsed"),
).select(
    "*",
    expr.error("parsed", "error_status").alias("parsed_error"),
    expr.extract("parsed", ["invoice_id"]).alias("extracted"),
)
```

## Things to know

- `ai_extract` can return different results for identical input on different runs; in
  testing, the number of extracted array items varied between runs. Treat extractions as
  model output and validate what matters.
- `ai_extract` and `ai_classify` accept at most 128,000 tokens of input in total
  (content plus schema/labels plus instructions).
- Newer runtimes ship native PySpark functions for some AI Functions (for example
  `pyspark.sql.functions.ai_extract`), but which ones exist depends on the runtime
  version. This package builds the SQL expression instead, so it behaves the same on every
  runtime from 17.3 on.
- Each public function's docstring links the official page it was checked against.

## Running integration tests

Integration tests call real AI Functions (billed as `AI_FUNCTIONS`) through Databricks Connect
on serverless compute. They are skipped unless these environment variables are set:

| Variable | Meaning |
|---|---|
| `DBX_AI_UTILS_IT_PROFILE` | Databricks CLI profile to authenticate with |
| `DBX_AI_UTILS_IT_CATALOG` | Catalog the tests may write to |
| `DBX_AI_UTILS_IT_SCHEMA` | Schema created (if missing) for test tables and the `fixtures` volume |

```bash
pip install -e ".[dev]"
export DBX_AI_UTILS_IT_PROFILE=<profile> DBX_AI_UTILS_IT_CATALOG=<catalog> DBX_AI_UTILS_IT_SCHEMA=<schema>
pytest -m integration
```

The tests upload the synthetic documents in `tests/fixtures/` to the volume and drop every
table they create. Regenerate the fixtures with `python tests/fixtures/make_fixtures.py`.

## License

Apache-2.0
