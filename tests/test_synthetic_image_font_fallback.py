"""Without system fonts, receipt images must still be drawn at a size OCR can read."""

from pathlib import Path

import pytest

PIL = pytest.importorskip("PIL")
from PIL import ImageFont  # noqa: E402

from lakelogic.core import synthetic_documents as sd  # noqa: E402


def test_no_system_fonts_uses_a_full_size_default(monkeypatch, tmp_path: Path):
    real_truetype = ImageFont.truetype
    sizes = []

    def no_system_fonts(font=None, *a, **k):
        if isinstance(font, str) and font in ("arial.ttf", "DejaVuSans.ttf", "LiberationSans-Regular.ttf"):
            raise OSError("not installed")
        return real_truetype(font, *a, **k)

    real_default = ImageFont.load_default

    def record_default(*a, **k):
        sizes.append(k.get("size"))
        return real_default(*a, **k)

    monkeypatch.setattr(ImageFont, "truetype", no_system_fonts)
    monkeypatch.setattr(ImageFont, "load_default", record_default)
    path = sd._write_image(tmp_path / "receipt", "Receipt", ["VAT incl. GBP 5.81"], "jpg")
    assert path.exists()
    # The ~10px bitmap default lost "VAT incl. GBP" to OCR (RideFlow, 2026-11-29).
    assert sizes and all(s == 44 for s in sizes)
