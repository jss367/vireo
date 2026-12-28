"""Compose one JPEG contact sheet from several photos' images.

Pure image composition with no catalog, config or Flask dependency: a caller
hands over one ``SheetCell`` per photo (label lines plus an image, or the
words that say why there is none) and gets back the JPEG and its layout.

Every cell is drawn, in caller order, and carries its position (1..N) as a
badge on the image so a reader can refer to a cell. A cell without an image
shows its ``failure`` text in the image area, so a missing photo is never a
silent gap. The sheet is at most ``MAX_SHEET_WIDTH`` pixels wide.
"""

from __future__ import annotations

import io
from dataclasses import dataclass
from typing import TYPE_CHECKING

from PIL import Image, ImageDraw, ImageFont

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

#: Widest sheet, so a vision model reads it without downscaling.
MAX_SHEET_WIDTH = 2000
#: Most photos on one sheet: twelve cells in four columns stay legible.
MAX_SHEET_PHOTOS = 12
MAX_COLUMNS = 6
#: A cell never grows wider than this, so a one-photo sheet stays small.
MAX_CELL_WIDTH = 960
#: Longest edge of the whole-frame inset handed to a subject cell.
INSET_SOURCE_EDGE = 320

_MARGIN = 8
_GAP = 8
_BACKGROUND = (24, 24, 24)
_IMAGE_BACKGROUND = (0, 0, 0)
_FAILURE_BACKGROUND = (64, 28, 28)
_TEXT = (236, 236, 236)
_BADGE = (255, 214, 10)
_BADGE_TEXT = (0, 0, 0)
_INSET_OUTLINE = (255, 255, 255)


@dataclass(frozen=True)
class SheetCell:
    """One photo's cell: label lines and an image, or why there is no image.

    ``inset`` is a small copy of the whole frame drawn in the cell's corner
    when ``image`` is a crop of it, and ``inset_box`` (fractions ``x``, ``y``,
    ``w``, ``h`` of the frame) outlines where that crop lies.
    """

    lines: tuple[str, ...] = ()
    image: Image.Image | None = None
    inset: Image.Image | None = None
    inset_box: Mapping[str, float] | None = None
    failure: str | None = None


@dataclass(frozen=True)
class ContactSheet:
    """The composed JPEG and the layout a caller reports alongside it."""

    jpeg: bytes
    width: int
    height: int
    columns: int
    rows: int


@dataclass(frozen=True)
class _Layout:
    columns: int
    rows: int
    cell_width: int
    image_height: int
    label_height: int
    font_size: int

    @property
    def cell_height(self) -> int:
        return self.image_height + self.label_height

    @property
    def width(self) -> int:
        return 2 * _MARGIN + self.columns * self.cell_width + (self.columns - 1) * _GAP

    @property
    def height(self) -> int:
        return 2 * _MARGIN + self.rows * self.cell_height + (self.rows - 1) * _GAP


def default_columns(count: int) -> int:
    """Columns for ``count`` cells: up to three across, four for larger sheets."""
    if count <= 3:
        return max(count, 1)
    return 3 if count <= 6 or count == 9 else 4


def fit_for_sheet(frame: Image.Image) -> Image.Image:
    """An RGB copy of ``frame`` no larger than a cell can show."""
    image = frame.convert("RGB")
    image.thumbnail((MAX_CELL_WIDTH, MAX_CELL_WIDTH), Image.Resampling.LANCZOS)
    return image


def autofocus_pair(frame: Image.Image, center: tuple[float, float]) -> Image.Image:
    """An overview and an enlarged camera focus window, without inferring a subject."""
    width, height = frame.size
    # A fifth of the shorter side keeps context around a small, off-center bird.
    edge = max(1, round(min(width, height) / 5))
    x = min(width - edge, max(0, round(center[0] * width - edge / 2)))
    y = min(height - edge, max(0, round(center[1] * height - edge / 2)))
    side = (MAX_CELL_WIDTH - _GAP) // 2
    overview = frame.convert("RGB")
    overview.thumbnail((side, side), Image.Resampling.LANCZOS)
    sx, sy = overview.width / width, overview.height / height
    ImageDraw.Draw(overview).rectangle((x * sx, y * sy, (x + edge) * sx, (y + edge) * sy),
                                       outline=_BADGE, width=2)
    detail = frame.crop((x, y, x + edge, y + edge)).resize((side, side), Image.Resampling.LANCZOS)
    pair = Image.new("RGB", (overview.width + _GAP + side, side), _IMAGE_BACKGROUND)
    pair.paste(overview, (0, (side - overview.height) // 2))
    pair.paste(detail, (overview.width + _GAP, 0))
    return pair


def subject_views(frame: Image.Image, crop: Mapping[str, float]) -> tuple[Image.Image, Image.Image]:
    """``(subject, inset)``: ``crop`` cut from ``frame``, and the small whole frame.

    ``crop`` holds fractions ``x``, ``y``, ``w``, ``h`` of ``frame``. The
    caller may close ``frame`` afterwards; both results are independent copies.
    """
    width, height = frame.size
    left = min(max(round(crop["x"] * width), 0), width - 1)
    top = min(max(round(crop["y"] * height), 0), height - 1)
    right = min(max(round((crop["x"] + crop["w"]) * width), left + 1), width)
    bottom = min(max(round((crop["y"] + crop["h"]) * height), top + 1), height)
    subject = frame.crop((left, top, right, bottom))
    try:
        fitted = fit_for_sheet(subject)
    finally:
        subject.close()
    inset = frame.convert("RGB")
    inset.thumbnail((INSET_SOURCE_EDGE, INSET_SOURCE_EDGE), Image.Resampling.LANCZOS)
    return fitted, inset


def _plan(count: int, columns: int | None, label_lines: int) -> _Layout:
    wanted = columns if columns is not None else default_columns(count)
    cols = max(1, min(wanted, MAX_COLUMNS, count))
    rows = -(-count // cols)
    cell_width = min((MAX_SHEET_WIDTH - 2 * _MARGIN - (cols - 1) * _GAP) // cols, MAX_CELL_WIDTH)
    font_size = max(14, min(cell_width // 28, 24))
    label_height = label_lines * (font_size + 6) + 6 if label_lines else 0
    return _Layout(cols, rows, cell_width, cell_width * 2 // 3, label_height, font_size)


def _font(size: int) -> ImageFont.ImageFont | ImageFont.FreeTypeFont:
    return ImageFont.load_default(size=size)


def _fit_text(draw: ImageDraw.ImageDraw, text: str, font: ImageFont.ImageFont | ImageFont.FreeTypeFont,
              width: int) -> str:
    """``text``, with its middle replaced by an ellipsis until it fits ``width``.

    The end survives because a filename's last characters (its frame number)
    are what tells one burst frame from the next.
    """
    if draw.textlength(text, font=font) <= width:
        return text
    head, tail = text[: len(text) // 2], text[len(text) // 2:]
    while (head or tail) and draw.textlength(f"{head}...{tail}", font=font) > width:
        if len(head) >= len(tail):
            head = head[:-1]
        else:
            tail = tail[1:]
    return f"{head}...{tail}"


def _wrap(draw: ImageDraw.ImageDraw, text: str, font: ImageFont.ImageFont | ImageFont.FreeTypeFont,
          width: int, max_lines: int) -> list[str]:
    lines: list[str] = []
    current = ""
    for word in text.split():
        trial = f"{current} {word}".strip()
        if current and draw.textlength(trial, font=font) > width:
            lines.append(current)
            current = word
        else:
            current = trial
    lines.append(current)
    if len(lines) > max_lines:
        lines = [*lines[:max_lines - 1], " ".join(lines[max_lines - 1:])]
    return [_fit_text(draw, line, font, width) for line in lines]


def _paste_contained(sheet: Image.Image, image: Image.Image, box: tuple[int, int, int, int]) -> None:
    """Draw all of ``image`` inside ``box``, centered, enlarging at most 2x."""
    left, top, width, height = box
    scale = min(width / image.width, height / image.height, 2.0)
    size = (max(1, round(image.width * scale)), max(1, round(image.height * scale)))
    resized = image.convert("RGB").resize(size, Image.Resampling.LANCZOS)
    sheet.paste(resized, (left + (width - size[0]) // 2, top + (height - size[1]) // 2))
    resized.close()


def _draw_inset(sheet: Image.Image, draw: ImageDraw.ImageDraw, cell: SheetCell,
                box: tuple[int, int, int, int]) -> None:
    """The whole frame in the image area's bottom-right corner, crop outlined."""
    inset = cell.inset
    if inset is None:
        return
    left, top, width, height = box
    scale = min(width * 0.28 / inset.width, height * 0.36 / inset.height)
    size = (max(1, round(inset.width * scale)), max(1, round(inset.height * scale)))
    small = inset.convert("RGB").resize(size, Image.Resampling.LANCZOS)
    x, y = left + width - size[0] - 6, top + height - size[1] - 6
    sheet.paste(small, (x, y))
    small.close()
    draw.rectangle((x - 1, y - 1, x + size[0], y + size[1]), outline=_INSET_OUTLINE, width=1)
    crop = cell.inset_box
    if crop is not None:
        # A subject smaller than an inset pixel still gets a visible (>= 1 px)
        # outline; Pillow rejects rectangles whose far edge precedes the near one.
        x0, y0 = x + round(crop["x"] * size[0]), y + round(crop["y"] * size[1])
        x1 = max(x0, x + round((crop["x"] + crop["w"]) * size[0]) - 1)
        y1 = max(y0, y + round((crop["y"] + crop["h"]) * size[1]) - 1)
        draw.rectangle((x0, y0, x1, y1), outline=_BADGE, width=2)


def _draw_cell(sheet: Image.Image, draw: ImageDraw.ImageDraw, cell: SheetCell, position: int,
               origin: tuple[int, int], layout: _Layout, label_lines: int) -> None:
    left, top = origin
    font = _font(layout.font_size)
    area = (left, top, layout.cell_width, layout.image_height)
    edge = (left, top, left + layout.cell_width - 1, top + layout.image_height - 1)
    if cell.image is not None:
        draw.rectangle(edge, fill=_IMAGE_BACKGROUND)
        _paste_contained(sheet, cell.image, area)
        _draw_inset(sheet, draw, cell, area)
    else:
        draw.rectangle(edge, fill=_FAILURE_BACKGROUND)
        words = _wrap(draw, cell.failure or "No image", font, layout.cell_width - 32, 6)
        line_height = layout.font_size + 6
        y = top + (layout.image_height - line_height * len(words)) // 2
        for line in words:
            draw.text((left + 16, y), line, fill=_TEXT, font=font)
            y += line_height
    badge_font = _font(layout.font_size + 6)
    number = str(position)
    badge_width = round(draw.textlength(number, font=badge_font)) + 16
    draw.rectangle((left, top, left + badge_width, top + layout.font_size + 16), fill=_BADGE)
    draw.text((left + 8, top + 4), number, fill=_BADGE_TEXT, font=badge_font)
    y = top + layout.image_height + 4
    for line in cell.lines[:label_lines]:
        draw.text((left + 2, y), _fit_text(draw, line, font, layout.cell_width - 4), fill=_TEXT, font=font)
        y += layout.font_size + 6


def compose_contact_sheet(
    cells: Sequence[SheetCell], *, columns: int | None = None, labels: bool = True, quality: int = 85,
) -> ContactSheet:
    """Draw ``cells`` left to right, top to bottom, as one JPEG.

    ``columns`` defaults to ``default_columns`` and is held to the cell count
    and ``MAX_COLUMNS``. With ``labels`` off the label lines are left out;
    the position badge and a failure's words are always drawn.
    """
    if not cells:
        raise ValueError("A contact sheet needs at least one cell")
    if len(cells) > MAX_SHEET_PHOTOS:
        raise ValueError(f"A contact sheet holds at most {MAX_SHEET_PHOTOS} photos")
    label_lines = max(len(cell.lines) for cell in cells) if labels else 0
    layout = _plan(len(cells), columns, label_lines)
    sheet = Image.new("RGB", (layout.width, layout.height), _BACKGROUND)
    try:
        draw = ImageDraw.Draw(sheet)
        for index, cell in enumerate(cells):
            origin = (
                _MARGIN + (index % layout.columns) * (layout.cell_width + _GAP),
                _MARGIN + (index // layout.columns) * (layout.cell_height + _GAP),
            )
            _draw_cell(sheet, draw, cell, index + 1, origin, layout, label_lines)
        buffer = io.BytesIO()
        sheet.save(buffer, format="JPEG", quality=quality)
    finally:
        sheet.close()
    return ContactSheet(buffer.getvalue(), layout.width, layout.height, layout.columns, layout.rows)
