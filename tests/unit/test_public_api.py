import inspect

import dbx_ai_utils


def test_public_api_surface() -> None:
    assert dbx_ai_utils.__version__ == "0.1.0"
    for name in dbx_ai_utils.__all__:
        assert hasattr(dbx_ai_utils, name), name


def test_wrappers_are_functions_not_modules() -> None:
    for name in ("parse_document", "extract", "classify", "explode_variant", "split_errors"):
        assert inspect.isfunction(getattr(dbx_ai_utils, name)), name
    assert inspect.ismodule(dbx_ai_utils.expr)
    assert inspect.ismodule(dbx_ai_utils.errors)


def test_public_functions_link_official_docs() -> None:
    for func in (dbx_ai_utils.parse_document, dbx_ai_utils.extract, dbx_ai_utils.classify):
        doc = func.__doc__ or ""
        assert "https://docs.databricks.com/" in doc, func.__name__
        assert "Checked against docs: 2026-11-29" in doc, func.__name__
