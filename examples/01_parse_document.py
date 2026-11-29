# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Parse documents with `parse_document`
# MAGIC
# MAGIC **What this notebook does:** turns PDFs (or images / Office files) stored in a Unity
# MAGIC Catalog volume into structured data with Databricks' `ai_parse_document`, using one
# MAGIC Python call instead of hand-written SQL.
# MAGIC
# MAGIC **What you need:** Databricks Runtime 17.3+ or serverless (environment 3+), a volume
# MAGIC with a few documents in it, and a schema you can create tables in. On serverless, check
# MAGIC the **Environment** side panel: version 2 runs Python 3.11, where the package will not
# MAGIC install.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1 | Install the package |
# MAGIC | 2 | Say where the documents are and where results go |
# MAGIC | 3 | Parse: one call, the AI Function runs once |
# MAGIC | 4 | Look at the result |
# MAGIC | 5 | Separate documents that failed |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Install
# MAGIC
# MAGIC `%pip install` adds the package to this notebook's Python environment only. Pin a tag
# MAGIC (`@v0.1.0`) so the notebook keeps working when the package changes. `restartPython()`
# MAGIC makes Python pick up the newly installed package.

# COMMAND ----------

# MAGIC %pip install git+https://github.com/RandyAnanda2003/dbx-ai-utils.git@v0.1.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Where things are
# MAGIC
# MAGIC Widgets are the boxes at the top of the notebook. Fill them in once; the cells below
# MAGIC read them, so nothing project-specific is hard-coded.
# MAGIC
# MAGIC - `source` — a volume folder (or a single file, or a glob like `.../*.pdf`).
# MAGIC - `parsed_table` — the Delta table the parse result is saved to.
# MAGIC - `json_dir` — a volume folder where one JSON file per document is written, so you can
# MAGIC   open the raw output and see exactly what the AI Function returned.

# COMMAND ----------

dbutils.widgets.text("source", "/Volumes/<catalog>/<schema>/<volume>/documents/")
dbutils.widgets.text("parsed_table", "<catalog>.<schema>.parsed_docs")
dbutils.widgets.text("json_dir", "/Volumes/<catalog>/<schema>/<volume>/parsed_json/")

source = dbutils.widgets.get("source")
parsed_table = dbutils.widgets.get("parsed_table")
json_dir = dbutils.widgets.get("json_dir")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Parse
# MAGIC
# MAGIC `parse_document` reads every file in `source` as bytes and calls `ai_parse_document` on
# MAGIC each one. Because we ask it to save (`output_table`, `output_json_dir`) and to print
# MAGIC (`show_example=True`), it runs the AI Function **once**, saves the result to the table,
# MAGIC and builds the JSON files and the printed example from that table. You pay once, and
# MAGIC every output shows the same values.
# MAGIC
# MAGIC `write_mode="overwrite"` lets you re-run this cell. The default (`"error"`) refuses to
# MAGIC replace an existing table, so a re-run never overwrites data you didn't mean to.
# MAGIC
# MAGIC **Toy example: one PDF goes in.**
# MAGIC
# MAGIC | path | content |
# MAGIC |---|---|
# MAGIC | `/Volumes/.../invoice.pdf` | `%PDF-1.3 ...` (bytes) |
# MAGIC
# MAGIC **What comes out:**
# MAGIC
# MAGIC | path | modificationTime | length | parsed (VARIANT) | parsed_error |
# MAGIC |---|---|---|---|---|
# MAGIC | `/Volumes/.../invoice.pdf` | 2026-11-29 08:00 | 1063 | `{"document": {"elements": [{"type": "text", "content": "INVOICE INV-001", ...}, ...], "pages": [...]}, "error_status": null, "metadata": {...}}` | `NULL` |
# MAGIC
# MAGIC The bytes column `content` is dropped; it would only make the table big.

# COMMAND ----------

from dbx_ai_utils import parse_document

parsed = parse_document(
    source,
    output_table=parsed_table,
    output_json_dir=json_dir,
    show_example=True,
    write_mode="overwrite",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Look at the result
# MAGIC
# MAGIC `parsed` is a VARIANT column, which is semi-structured data like JSON. Read inside it with
# MAGIC `:` paths and cast the value you need. Here we count the elements (text blocks, tables,
# MAGIC figures) found in each document.

# COMMAND ----------

display(
    parsed.selectExpr(
        "path",
        "size(CAST(parsed:document.elements AS ARRAY<VARIANT>)) AS n_elements",
        "parsed_error",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 — Documents that failed
# MAGIC
# MAGIC A file that is not a valid document is **not** dropped. It stays in the table with the
# MAGIC error text in `parsed_error`. `split_errors` gives you the two groups explicitly, so
# MAGIC nothing goes missing without you noticing.

# COMMAND ----------

from dbx_ai_utils import split_errors

ok, failed = split_errors(parsed)
print(f"{ok.count()} parsed, {failed.count()} failed")
display(failed.select("path", "parsed_error"))
