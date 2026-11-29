from dbx_ai_utils.errors import DOC_URLS, AIFunctionUnavailableError, translate_spark_error


def test_translate_unresolved_routine() -> None:
    exc = Exception("[UNRESOLVED_ROUTINE] Cannot resolve routine `ai_extract` on search path")
    out = translate_spark_error(exc, "ai_extract")
    assert isinstance(out, AIFunctionUnavailableError)
    assert "17.3" in str(out)
    assert DOC_URLS["ai_extract"] in str(out)
    assert "SQL Classic" in str(out)
    assert out.__cause__ is exc


def test_translate_other_errors_pass_through() -> None:
    exc = ValueError("boom")
    assert translate_spark_error(exc, "ai_extract") is exc


def test_doc_urls_cover_v01_functions() -> None:
    assert DOC_URLS["ai_parse_document"].endswith("/functions/ai_parse_document")
    assert set(DOC_URLS) == {"ai_parse_document", "ai_extract", "ai_classify"}
