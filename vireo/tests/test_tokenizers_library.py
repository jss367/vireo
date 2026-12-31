"""Vireo's tokenizing works with the installed ``tokenizers`` library.

The classifier and text-search tests fake the tokenizer, so they pass even
when the library no longer has the methods Vireo calls.
"""
import json
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
import text_encoder
from classifier import _load_tokenizer, _tokenize


@pytest.fixture
def tokenizer(tmp_path):
    """The real library reading a small word-level ``tokenizer.json``."""
    path = tmp_path / "tokenizer.json"
    path.write_text(json.dumps({
        "version": "1.0",
        "truncation": None,
        "padding": None,
        "added_tokens": [],
        "normalizer": {"type": "Lowercase"},
        "pre_tokenizer": {"type": "Whitespace"},
        "post_processor": None,
        "decoder": None,
        "model": {
            "type": "WordLevel",
            "vocab": {"[UNK]": 0, "fennec": 1, "fox": 2, "sparrow": 3},
            "unk_token": "[UNK]",
        },
    }))
    return _load_tokenizer(str(path))


def test_species_labels_are_tokenized_and_padded(tokenizer):
    tokens = _tokenize(tokenizer, ["Fennec Fox", "Sparrow"], context_length=4)
    assert tokens.tolist() == [[1, 2, 0, 0], [3, 0, 0, 0]]


def test_long_label_is_cut_to_the_context_length(tokenizer):
    assert _tokenize(tokenizer, ["fox " * 6], context_length=4).tolist() == [[2, 2, 2, 2]]


def test_search_text_is_tokenized(tokenizer):
    session = MagicMock()
    session.run.return_value = [np.array([[3.0, 4.0]])]
    with patch.object(text_encoder, "_get_text_session", return_value=(session, "text", tokenizer)):
        vector = text_encoder.encode_text("fennec fox", "any-model")
    assert session.run.call_args.args[1]["text"][0, :3].tolist() == [1, 2, 0]
    assert vector.tolist() == pytest.approx([0.6, 0.8])
