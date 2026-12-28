"""Unit tests for attachment filename and content-type resolution."""

import pytest

from target_rillet.attachment_helpers import resolve_attachment_filename_and_type


@pytest.mark.parametrize(
    ("name", "content", "content_type", "expected"),
    [
        ("invoice", b"%PDF-1.7", "application/octet-stream", ("invoice.pdf", "application/pdf")),
        ("receipt.jpeg", b"\xff\xd8\xff", "image/jpeg", ("receipt.jpeg", "image/jpeg")),
        ("report", b"\x89PNG\r\n\x1a\n", "text/plain", ("report.png", "image/png")),
        ("letter", b"{\\rtf1", "application/octet-stream", ("letter.rtf", "application/rtf")),
        ("unknown", b"data", "application/octet-stream", ("unknown.bin", "application/octet-stream")),
    ],
)
def test_resolve_attachment_filename_and_type_uses_content_signature(
    name, content, content_type, expected
):
    assert resolve_attachment_filename_and_type(name, content, content_type) == expected


def test_resolve_attachment_filename_and_type_preserves_equivalent_tiff_extension():
    assert resolve_attachment_filename_and_type(
        "scan.tiff", b"II*\x00", "application/octet-stream"
    ) == ("scan.tiff", "image/tiff")
