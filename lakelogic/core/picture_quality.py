"""Whether a photo or scan is too dark or too blurred to be sure of what it says.

Measured from the pixels. On 12 test photos (2026-12-12) the paper's brightness was 115 to 127 on
the dark ones and 209 and up on the rest; edge sharpness was 0.13 to 0.15 on the blurred ones and
0.53 and up on the sharp ones. A dark but sharp photo reads perfectly: blur is what loses words.
"""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any, List, Union

#: The brightness of the paper (0 to 255, the 90th percentile) under which a photo is dark.
DARK_BELOW = 150
#: How much of the paper-to-ink range the sharpest edges cross in one pixel.
BLURRED_BELOW = 0.3


def picture_condition(picture: Union[str, Path, bytes, Any]) -> List[str]:
    """``["dark", "blurred"]``, either, or nothing, for a path, the bytes of a picture or a PIL
    image. Empty when it cannot be measured (not a picture, or numpy / Pillow not installed)."""
    try:
        import numpy as np
        from PIL import Image

        if hasattr(picture, "convert"):
            grey = np.asarray(picture.convert("L"), dtype="float32")
        else:
            with Image.open(io.BytesIO(picture) if isinstance(picture, bytes) else str(picture)) as image:
                grey = np.asarray(image.convert("L"), dtype="float32")
        paper, ink = float(np.percentile(grey, 90)), float(np.percentile(grey, 0.5))
        dark = ["dark"] if paper < DARK_BELOW else []
        if paper - ink < 8:  # one flat colour: no writing to judge by
            return dark
        edges = float(np.percentile(np.abs(np.diff(grey, axis=1)), 99.8)) / (paper - ink)
    except Exception:  # noqa: BLE001 - a picture that cannot be measured has no known condition
        return []
    return dark + (["blurred"] if edges < BLURRED_BELOW else [])
