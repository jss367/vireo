"""Find a subject in a nearby exposure without chaining unverified boxes."""

import cv2
import numpy as np
from clipped_subjects import iou


def raster(image):
    from PIL import Image

    with image.convert("L") as gray:
        gray.thumbnail((640, 640), Image.Resampling.BILINEAR)
        return np.asarray(gray)


def _pixels(box, width, height):
    x, y, w, h = (box[k] for k in "xywh")
    return (max(0, round(x * width)), max(0, round(y * height)),
            min(width, round((x+w) * width)), min(height, round((y+h) * height)))


def _locate(source, target, box):
    height, width = source.shape
    x, y, right, bottom = _pixels(box, width, height)
    w, h = right - x, bottom - y
    template = source[y:bottom, x:right]
    if min(w, h) < 8 or w*h > width*height*.65 or template.std() < 5:
        return None
    dx, dy = width // 5, height // 5
    left, top = max(0, x-dx), max(0, y-dy)
    window = target[top:bottom+dy, left:right+dx]
    response = cv2.matchTemplate(window, template, cv2.TM_CCOEFF_NORMED)
    _, score, _, (u, v) = cv2.minMaxLoc(response)
    if not .78 <= score <= 1:
        return None
    # Repeating foliage and rows of similar birds can give several equally
    # plausible peaks. Ignore the immediate neighborhood of the best one.
    response[max(0, v-h//3):v+h//3+1, max(0, u-w//3):u+w//3+1] = -1
    if response.max() > score - .04:
        return None
    x0, y0 = (left + u) / width, (top + v) / height
    return dict(x=x0, y=y0, w=min(w / width, 1 - x0), h=min(h / height, 1 - y0))


def track(source, target, box):
    """Require a unique, reversible match and agreement inside the region."""
    if source.shape != target.shape:
        return None
    candidate = _locate(source, target, box)
    if candidate is None:
        return None
    reverse = _locate(target, source, candidate)
    if not reverse or iou(reverse, box) < .7:
        return None
    height, width = source.shape
    x, y, right, bottom = _pixels(box, width, height)
    u, v, end, base = _pixels(candidate, width, height)
    # Compare the interior separately so a sharp branch along the edge
    # cannot carry the score after the animal has left.
    dx, dy = (right-x)//4, (bottom-y)//4
    a = source[y+dy:bottom-dy, x+dx:right-dx]
    b = target[v+dy:base-dy, u+dx:end-dx]
    if min(a.std(), b.std()) < 5 or np.corrcoef(a.ravel(), b.ravel())[0, 1] < .65:
        return None
    return candidate
