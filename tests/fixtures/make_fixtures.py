"""Regenerate the synthetic documents used by the integration tests."""

from pathlib import Path

from fpdf import FPDF

FIXTURES_DIR = Path(__file__).parent
INVOICE_LINES = (
    "INVOICE INV-001",
    "Vendor: Acme Supplies",
    "Total: 120.50 USD",
    "Note: urgent delivery requested",
)


def write_sample_invoice(path: Path) -> None:
    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Helvetica", size=14)
    for line in INVOICE_LINES:
        pdf.cell(text=line, new_x="LMARGIN", new_y="NEXT")
    pdf.output(str(path))


def main() -> None:
    write_sample_invoice(FIXTURES_DIR / "sample_invoice.pdf")
    (FIXTURES_DIR / "not_a_document.pdf").write_bytes(b"this is not a pdf")


if __name__ == "__main__":
    main()
