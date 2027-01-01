"""The pieces of a rewritten file must always rebuild it exactly."""

import random

import file_delta
from hypothesis import given, settings
from hypothesis import strategies as st


def rebuild(old, pieces):
    return b"".join(p if isinstance(p, bytes) else old[p[0]:p[0] + p[1]] for p in pieces)


def test_moved_image_data_is_named_instead_of_sent():
    image = random.Random(1).randbytes(3_000_000)
    old = b"header 2023:09:24 07:11:00" + image + b"trailer"
    new = b"a longer header 2023:09:24 15:11:00+01:00" + image + b"trailer"
    pieces = file_delta.describe_changes(old, new)
    assert rebuild(old, pieces) == new
    assert file_delta.new_bytes(pieces) < 200


def test_an_unrelated_file_is_sent_whole():
    rng = random.Random(2)
    old, new = rng.randbytes(400_000), rng.randbytes(500_000)
    pieces = file_delta.describe_changes(old, new)
    assert rebuild(old, pieces) == new
    assert file_delta.new_bytes(pieces) == len(new)


def test_empty_files():
    assert file_delta.describe_changes(b"", b"") == []
    assert rebuild(b"", file_delta.describe_changes(b"", b"abc")) == b"abc"
    assert file_delta.describe_changes(b"abc", b"") == []


@settings(deadline=None)
@given(st.randoms(use_true_random=False), st.lists(
    st.tuples(st.sampled_from(["keep", "insert", "drop", "zeros", "repeat"]), st.integers(0, 900)), max_size=12))
def test_any_edit_rebuilds_exactly(rng, edits):
    old = rng.randbytes(2000) + bytes(1500) + rng.randbytes(2000)
    new, at = b"", 0
    for kind, size in edits:
        if kind == "keep":
            new, at = new + old[at:at + size], at + size
        elif kind == "insert":
            new += rng.randbytes(size)
        elif kind == "drop":
            at += size
        elif kind == "zeros":
            new += bytes(size)
        else:
            new += old[:size]
    assert rebuild(old, file_delta.describe_changes(old, new)) == new
