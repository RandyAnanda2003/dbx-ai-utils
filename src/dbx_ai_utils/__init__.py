"""Thin wrappers around Databricks AI Functions.

- ``parse_document``, ``extract``, ``classify``: one-call wrappers (``_parse``,
  ``_extract``, ``_classify``) that add per-step error columns, skip rows that already
  failed, and run the AI Function once when results are saved or printed (``_runner``).
- ``explode_variant``, ``split_errors``: working with results (``helpers``).
- ``configure``: per-notebook settings such as the staging schema (``config``).
- ``expr``: side-effect-free ``Column`` expressions for Lakeflow / DLT and streaming.
- ``errors``: the exceptions this package raises.
"""

from dbx_ai_utils import errors, expr
from dbx_ai_utils._classify import classify
from dbx_ai_utils._extract import extract
from dbx_ai_utils._parse import parse_document
from dbx_ai_utils.config import configure
from dbx_ai_utils.helpers import explode_variant, split_errors

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "classify",
    "configure",
    "errors",
    "explode_variant",
    "expr",
    "extract",
    "parse_document",
    "split_errors",
]
