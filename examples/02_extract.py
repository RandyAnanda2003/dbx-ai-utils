# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Extract fields with `extract`
# MAGIC
# MAGIC **What this notebook does:** reads the parsed documents from notebook 01 and pulls out
# MAGIC the fields you define with `ai_extract`, then turns an array field into rows.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1 | Install and point at the parsed table |
# MAGIC | 2 | Describe the fields you want (the schema) |
# MAGIC | 3 | Extract: one call |
# MAGIC | 4 | Read the values out of the VARIANT |
# MAGIC | 5 | One row per array item with `explode_variant` |

# COMMAND ----------

# MAGIC %pip install git+https://github.com/RandyAnanda2003/dbx-ai-utils.git@v0.1.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Where things are
# MAGIC
# MAGIC `parsed_table` is the table notebook 01 wrote. `extract` accepts a table name directly,
# MAGIC so there is nothing to load by hand.

# COMMAND ----------

dbutils.widgets.text("parsed_table", "<catalog>.<schema>.parsed_docs")
dbutils.widgets.text("extracted_table", "<catalog>.<schema>.extracted_docs")
dbutils.widgets.text("json_dir", "/Volumes/<catalog>/<schema>/<volume>/extracted_json/")

parsed_table = dbutils.widgets.get("parsed_table")
extracted_table = dbutils.widgets.get("extracted_table")
json_dir = dbutils.widgets.get("json_dir")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — The schema
# MAGIC
# MAGIC The schema tells the model what to look for. It is a plain Python dict:
# MAGIC
# MAGIC - `type` is one of `string`, `integer`, `number`, `boolean`, `enum`, `object`, `array`.
# MAGIC   Types are validated, so a `number` field never comes back as text.
# MAGIC - `description` guides the model; write it like you'd brief a colleague.
# MAGIC - `enum` restricts the answer to your `labels`. Use it for any field that must come
# MAGIC   from a fixed list; you don't need a separate classify call for that.
# MAGIC
# MAGIC The package turns the dict into the JSON string `ai_extract` expects, escaping quotes
# MAGIC safely.

# COMMAND ----------

schema = {
    "invoice_id": {"type": "string", "description": "Invoice number, e.g. INV-001"},
    "vendor": {"type": "string", "description": "Company that issued the invoice"},
    "total": {"type": "number", "description": "Total amount due"},
    "currency": {"type": "enum", "labels": ["USD", "EUR", "IDR"]},
    "line_items": {
        "type": "array",
        "items": {
            "type": "object",
            "properties": {
                "description": {"type": "string"},
                "amount": {"type": "number"},
            },
        },
    },
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Extract
# MAGIC
# MAGIC `extract` uses the `parsed` column by default. `ai_extract` reads the parse result
# MAGIC directly, so there is no "flatten to text" step. Documents that failed parsing are
# MAGIC **not** sent to the model; they get `extracted_error = "skipped: upstream error"`.
# MAGIC
# MAGIC `options` go to `ai_extract` unchanged. Version `2.1` is pinned by default; here we
# MAGIC also ask for confidence scores.
# MAGIC
# MAGIC **Toy example: one parsed invoice goes in** (`parsed` holds the elements of a PDF that says
# MAGIC *"INVOICE INV-001 … Total: 120.50 USD"*).
# MAGIC
# MAGIC **What comes out in `extracted`** (each value is wrapped in an object with `value` and,
# MAGIC because we asked, `confidence_score`):
# MAGIC
# MAGIC ```json
# MAGIC {
# MAGIC   "response": {
# MAGIC     "invoice_id": {"value": "INV-001", "confidence_score": 0.98},
# MAGIC     "total": {"value": 120.5, "confidence_score": 0.97},
# MAGIC     "currency": {"value": "USD", "confidence_score": 0.99},
# MAGIC     "line_items": []
# MAGIC   },
# MAGIC   "error_message": null,
# MAGIC   "metadata": {"version": "2.1"}
# MAGIC }
# MAGIC ```

# COMMAND ----------

from dbx_ai_utils import extract

extracted = extract(
    parsed_table,
    schema,
    options={"enableConfidenceScores": True},
    output_table=extracted_table,
    output_json_dir=json_dir,
    show_example=True,
    write_mode="overwrite",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Read the values
# MAGIC
# MAGIC Every field is at `extracted:response.<field>.value`. `::string` / `::double` casts it
# MAGIC to a normal SQL type you can filter and aggregate on.

# COMMAND ----------

display(
    extracted.selectExpr(
        "path",
        "extracted:response.invoice_id.value::string AS invoice_id",
        "extracted:response.vendor.value::string AS vendor",
        "extracted:response.total.value::double AS total",
        "extracted:response.total.confidence_score::double AS total_confidence",
        "extracted_error",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 — One row per line item
# MAGIC
# MAGIC `line_items` is an array inside the VARIANT. `explode_variant` produces one row per
# MAGIC element (in an `item` column) and keeps the other columns, so every item still knows
# MAGIC its document.
# MAGIC
# MAGIC | path | extracted (…line_items) | → | path | item |
# MAGIC |---|---|---|---|---|
# MAGIC | a.pdf | `[{"description": ...}, {"description": ...}]` | → | a.pdf | `{"description": ...}` |
# MAGIC |  |  |  | a.pdf | `{"description": ...}` |
# MAGIC
# MAGIC A document with no line items produces no rows here.

# COMMAND ----------

from dbx_ai_utils import explode_variant

items = explode_variant(extracted, column="extracted", path="response.line_items")
display(
    items.selectExpr(
        "path",
        "item:description.value::string AS description",
        "item:amount.value::double AS amount",
    )
)
