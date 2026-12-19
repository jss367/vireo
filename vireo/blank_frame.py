"""Recognizing a blank frame: a photo whose every pixel has the same brightness.

A camera can write a frame with no picture in it (a failed sensor readout
saves a flat gray raster). Nothing can be detected or identified in such a
frame, and a species classifier asked about it still answers with a name.
``is_blank_frame`` is the test, taken on the frame subject detection decodes
(``detector.detect_animals``, 1280 px on the long side), so it costs no decode
of its own. The verdict is stored on the photo's MegaDetector run
(``detector_runs.blank_frame``), so it lasts as long as that run does: a
changed file is detected again and measured again with it.

The test is strict on purpose. The measure is the spread of 8-bit luminance,
brightest pixel minus darkest, and a frame is blank only at
``BLANK_FRAME_MAX_RANGE`` or less. Measured at 1280 px:

- the seven real blank frames this was built for, and a constant raster
  through JPEG at any quality: 0;
- a constant raster with pixel noise (sigma 0.5 to 4 levels): 2 to 12;
- a dark frame holding only sensor noise: 3 to 8;
- a gradient spanning 4 levels: 4; fog with a blob 6 levels darker: 9;
- a blown sky with a 3 px bird: 116; forty 3 px stars on black: 174;
- 2,500 working copies sampled from a real catalog: the blank frames at 0,
  then three black frames with a few hot pixels at 2, 3 and 9, then every
  other photo at 17 or more (the photos shot next to the blank frames: 152).

So anything a lens formed, however dark, foggy or blown out, measures well
above the limit. A frame of pure noise, or a black frame with hot pixels, is
left alone too: it is processed like any other photo, which costs a detector
run and nothing else.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from PIL import Image

# Brightest minus darkest 8-bit luminance at or below which a frame is blank.
# 1 instead of 0 allows one level of rounding in a color conversion; the
# flattest frame with any content measures 2 (see the module docstring).
BLANK_FRAME_MAX_RANGE = 1

# ``analysis_reasons`` entry for a blank frame, and the sentence shown with it.
BLANK_FRAME_REASON = "blank_frame"
BLANK_FRAME_EXPLANATION = (
    "This is a blank frame: every pixel has the same brightness, so there is "
    "nothing to detect or identify. Vireo did not run subject detection or "
    "species identification on it."
)


class BlankFrameDetections(list[Any]):
    """The empty detection list of a frame the detector did not run on.

    ``detector.detect_animals`` returns it for a blank frame. It is an empty
    list, so a caller that only counts boxes sees a frame with none; a caller
    that records the run checks the type and stores why there are none.
    """


def luminance_range(image: Image.Image) -> int:
    """Brightest minus darkest 8-bit luminance of ``image``."""
    darkest, brightest = image.convert("L").getextrema()
    return int(brightest) - int(darkest)


def is_blank_frame(image: Image.Image) -> bool:
    """Whether ``image`` has no picture in it (see the module docstring)."""
    return luminance_range(image) <= BLANK_FRAME_MAX_RANGE


def blank_frames_note(blank: int, retired: int = 0) -> str:
    """The sentence a detect step adds to its summary, or "" with no blank frame.

    ``blank`` photos were recognized as blank frames and skipped. ``retired``
    of them had a whole-frame species guess from an earlier run, removed by
    this one.
    """
    if not blank:
        return ""
    note = f"{blank} blank frame{'' if blank == 1 else 's'} skipped"
    if retired:
        note += (
            f" ({retired} whole-frame species guess{'' if retired == 1 else 'es'} "
            "from an earlier run removed)"
        )
    return note
