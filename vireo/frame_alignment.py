"""Align hand-held frames of one scene: focus brackets and exposure brackets.

Frames are compared as luminance at a bounded size. ``estimate_step`` returns
the affine map from one frame's coordinates to the next one's; a caller that
chains frames multiplies the steps (``homogeneous``) and resamples each frame
into the first one's coordinates with ``warp_to_reference``. The fit maximizes
a correlation coefficient, which ignores a gain or offset between the frames,
so it holds across the exposure steps of a bracket as well as focus steps.
"""

import numpy as np

# Alignment runs on a copy no larger than this; the transform is scaled up.
ALIGN_LONG_EDGE = 2048


def alignment_view(image: np.ndarray) -> tuple[np.ndarray, float]:
    """Luminance at alignment size, and that size as a fraction of the frame.

    ``image`` is RGB, or a single plane the caller has already reduced to
    what should be compared.
    """
    import cv2

    gray = cv2.cvtColor(image, cv2.COLOR_RGB2GRAY) if image.ndim == 3 else image
    scale = min(1.0, ALIGN_LONG_EDGE / max(gray.shape))
    if scale < 1.0:
        gray = cv2.resize(gray, None, fx=scale, fy=scale, interpolation=cv2.INTER_AREA)
    return gray.astype(np.float32), scale


def _coarse_shift(previous: np.ndarray, current: np.ndarray) -> tuple[float, float]:
    """Whole-frame translation from ``previous`` to ``current``, by phase
    correlation on small copies. It finds a hand-held shift of any size,
    which the iterative fit below cannot when it starts too far away."""
    import cv2

    factor = min(1.0, 256 / max(previous.shape))
    small = [
        cv2.resize(view, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA) if factor < 1.0 else view
        for view in (previous, current)
    ]
    window = cv2.createHanningWindow(small[0].shape[::-1], cv2.CV_32F)
    (dx, dy), response = cv2.phaseCorrelate(small[0], small[1], window)
    # A weak peak is no evidence of a shift; start the fit from no shift.
    if response < 0.05:
        return 0.0, 0.0
    return dx / factor, dy / factor


def estimate_step(previous: np.ndarray, current: np.ndarray) -> tuple[float, np.ndarray]:
    """Affine map from ``previous``'s coordinates to ``current``'s.

    Coarse to fine: each pass starts from the one before it, so the
    full-size pass only refines.
    """
    import cv2

    warp = np.eye(2, 3, dtype=np.float32)
    warp[:, 2] = _coarse_shift(previous, current)
    correlation = 0.0
    levels = max(1, min(4, int(np.log2(min(previous.shape) / 96))))
    for level in reversed(range(levels)):
        factor = 1.0 / (1 << level)
        if level:
            template = cv2.resize(previous, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA)
            image = cv2.resize(current, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA)
        else:
            template, image = previous, current
        warp[:, 2] *= factor
        criteria = (cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 30 if level == 0 else 100, 1e-6)
        correlation, warp = cv2.findTransformECC(template, image, warp, cv2.MOTION_AFFINE, criteria, None, 5)
        warp[:, 2] /= factor
    return float(correlation), warp


def homogeneous(affine: np.ndarray) -> np.ndarray:
    return np.vstack([affine, [0.0, 0.0, 1.0]]).astype(np.float64)


def warp_to_reference(image: np.ndarray, transform: np.ndarray, scale: float, *, mask: bool = False) -> np.ndarray:
    """Resample ``image`` into the first frame's coordinates.

    ``transform`` is in alignment-view coordinates; ``scale`` is the size of
    ``image`` relative to that view. Pixels from outside the frame are
    mirrored so the edge adds no false detail; the final crop removes them.
    """
    import cv2

    matrix = transform[:2].astype(np.float32).copy()
    matrix[:, 2] *= scale
    height, width = image.shape[:2]
    if mask:
        return cv2.warpAffine(image, matrix, (width, height), flags=cv2.INTER_NEAREST | cv2.WARP_INVERSE_MAP)
    return cv2.warpAffine(
        image, matrix, (width, height),
        flags=cv2.INTER_CUBIC | cv2.WARP_INVERSE_MAP, borderMode=cv2.BORDER_REFLECT,
    )
