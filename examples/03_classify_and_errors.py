# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Classify, follow errors, and use the expression layer
# MAGIC
# MAGIC **What this notebook does:** classifies the documents from notebook 02 with
# MAGIC `ai_classify`, shows how a failure in an early step is carried to the end, and shows the
# MAGIC `expr` functions you use inside Lakeflow / DLT pipelines.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1 | Install and point at the extracted table |
# MAGIC | 2 | Classify with labels and descriptions |
# MAGIC | 3 | Follow errors through the chain |
# MAGIC | 4 | The same calls as plain `Column`s (`expr`) |

# COMMAND ----------

# MAGIC %pip install git+https://github.com/RandyAnanda2003/dbx-ai-utils.git@v0.1.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("extracted_table", "<catalog>.<schema>.extracted_docs")
dbutils.widgets.text("staging_schema", "<catalog>.<schema>")

extracted_table = dbutils.widgets.get("extracted_table")
staging_schema = dbutils.widgets.get("staging_schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Classify
# MAGIC
# MAGIC Labels can be a list (`["urgent", "not_urgent"]`) or a dict of label → description. The
# MAGIC description helps the model when label names alone are ambiguous.
# MAGIC
# MAGIC We don't pass `output_table` here. To print an example the result still has to be saved
# MAGIC once, so we tell the package where it may put an auto-named table with `configure`.
# MAGIC
# MAGIC **Toy example.** In: the parsed invoice that says *"Note: urgent delivery requested"*.
# MAGIC Out, in `classified` (version 2.1, each label is an object with `value`):
# MAGIC
# MAGIC ```json
# MAGIC {"response": [{"value": "urgent"}], "error_message": null, "metadata": {"version": "2.1"}}
# MAGIC ```

# COMMAND ----------

import dbx_ai_utils
from dbx_ai_utils import classify

dbx_ai_utils.configure(staging_schema=staging_schema)

labels = {
    "urgent": "the document asks for fast action or has a near deadline",
    "not_urgent": "routine document with no time pressure",
}
classified = classify(extracted_table, labels, show_example=True)

display(classified.selectExpr("path", "classified:response[0].value::string AS label"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Errors are carried, never lost
# MAGIC
# MAGIC Each step adds its own error column. For a file that is not a real document:
# MAGIC
# MAGIC | path | parsed_error | extracted_error | classified_error |
# MAGIC |---|---|---|---|
# MAGIC | invoice.pdf | NULL | NULL | NULL |
# MAGIC | broken.pdf | `[{"error_message":"Unsupported file format: unknown","page_id":0}]` | `skipped: upstream error` | `skipped: upstream error` |
# MAGIC
# MAGIC The broken file was never sent to `ai_extract` or `ai_classify` (no cost), and the
# MAGIC original reason is still in `parsed_error`. `split_errors` looks at every `*_error`
# MAGIC column.

# COMMAND ----------

from dbx_ai_utils import split_errors

ok, failed = split_errors(classified)
display(failed.select("path", "parsed_error", "extracted_error", "classified_error"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — The expression layer (`expr`)
# MAGIC
# MAGIC `parse_document` / `extract` / `classify` save tables and print, which you cannot do
# MAGIC inside a Lakeflow / DLT table definition or on a streaming DataFrame. `dbx_ai_utils.expr`
# MAGIC gives the same AI calls as plain `Column`s that run nothing by themselves, so they fit
# MAGIC anywhere a column expression fits:
# MAGIC
# MAGIC ```python
# MAGIC import dlt
# MAGIC from dbx_ai_utils import expr
# MAGIC
# MAGIC @dlt.table
# MAGIC def parsed_docs():
# MAGIC     return (
# MAGIC         spark.read.format("binaryFile").load("/Volumes/.../documents/")
# MAGIC         .select("path", expr.parse_document("content").alias("parsed"))
# MAGIC         .select("*", expr.error("parsed", "error_status").alias("parsed_error"))
# MAGIC     )
# MAGIC ```

# COMMAND ----------

from dbx_ai_utils import expr

preview = spark.table(extracted_table).select(
    "path",
    expr.classify("parsed", ["urgent", "not_urgent"]).alias("label_result"),
)
display(preview.selectExpr("path", "label_result:response[0].value::string AS label"))
