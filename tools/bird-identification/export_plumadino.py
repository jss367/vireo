"""Export one local PlumaDINO ViT-S+/16 checkpoint for the square 320-pixel test."""

import argparse
import hashlib
import io
import math
from pathlib import Path

import numpy as np
import onnxruntime as ort
import torch
from safetensors.torch import load_file
from torch.nn import functional as F

CHECKPOINT = "006f7c98fcfb820b9d8d0202d2100d5d3bf2b16e8b2e1ba6069788e811bc0ab5"


class SquareClassifier(torch.nn.Module):
    """Fixed shape, one crop, all 400 patches fully covered. See README for the model revision."""

    def __init__(self, weights):
        super().__init__()
        self.weights = weights

    def linear(self, x, key):
        bias = self.weights[key + ".bias"]
        if key.endswith("qkv"):
            bias = bias * self.weights[key + ".bias_mask"]
        return F.linear(x, self.weights[key + ".weight"], bias)

    def norm(self, x, key, eps=1e-5):
        return F.layer_norm(x, (x.shape[-1],), self.weights[key + ".weight"], self.weights[key + ".bias"], eps=eps)

    def forward(self, x):
        w = self.weights
        patches = F.conv2d(x, w["backbone.patch_embed.proj.weight"], w["backbone.patch_embed.proj.bias"], stride=16)
        prefix = torch.cat([w["backbone.cls_token"], w["backbone.storage_tokens"]], 1)
        tokens = torch.cat([prefix, patches.flatten(2).transpose(1, 2)], 1)

        # Rotary positions on a 20 by 20 grid. Leave the five prefix tokens unrotated.
        axis = 2 * (torch.arange(20, dtype=torch.float32) + 0.5) / 20 - 1
        grid = torch.stack(torch.meshgrid(axis, axis, indexing="ij"), -1).reshape(-1, 2, 1)
        angles = grid * math.pi * 2 / w["backbone.rope_embed.periods"]
        theta = F.pad(angles.flatten(1).repeat(1, 2), (0, 0, 5, 0))
        sine, cosine = theta.sin(), theta.cos()

        def rotate(values):
            left, right = values.chunk(2, dim=-1)
            return cosine * values + sine * torch.cat([-right, left], -1)

        for index in range(12):
            key = f"backbone.blocks.{index}."
            qkv = self.linear(self.norm(tokens, key + "norm1"), key + "attn.qkv")
            query, keys, values = qkv.view(1, 405, 3, 6, 64).permute(2, 0, 3, 1, 4).unbind(0)
            attention = F.scaled_dot_product_attention(rotate(query), rotate(keys), values)
            combined = attention.transpose(1, 2).reshape(tokens.shape)
            tokens = tokens + w[key + "ls1.gamma"] * self.linear(combined, key + "attn.proj")
            hidden = self.norm(tokens, key + "norm2")
            gate = F.silu(self.linear(hidden, key + "mlp.w1"))
            features = gate * self.linear(hidden, key + "mlp.w2")
            tokens = tokens + w[key + "ls2.gamma"] * self.linear(features, key + "mlp.w3")

        features = self.norm(tokens, "backbone.norm")
        gates = w["readout.gates"]
        pooled = torch.cat([features[:, 0] * gates[0], features[:, 5:].mean(1) * gates[1]], dim=1)
        logits = self.linear(self.norm(pooled, "head.norm", 1e-6), "head")
        return logits.masked_fill(~w["active_mask"], -torch.inf)


@torch.no_grad()
def export(folder):
    path = folder / "model.safetensors"
    with path.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != CHECKPOINT:
            raise ValueError("Expected the PlumaDINO ViT-S+/16 checkpoint listed in the benchmark protocol")
    model = SquareClassifier(load_file(path)).eval()
    example = torch.randn(1, 3, 320, 320, generator=torch.Generator().manual_seed(42))
    output = io.BytesIO()
    torch.onnx.export(
        model, example, output, opset_version=18, dynamo=False, input_names=["pixel_values"], output_names=["logits"]
    )
    options = ort.SessionOptions()
    options.intra_op_num_threads = 2
    session = ort.InferenceSession(output.getvalue(), options, providers=["CPUExecutionProvider"])
    scores = session.run(None, {"pixel_values": example.numpy()})[0]
    np.testing.assert_allclose(scores, model(example).numpy(), atol=1e-4, rtol=1e-4)
    with (folder / "model.onnx").open("xb") as target:
        target.write(output.getvalue())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    torch.set_num_threads(2)
    export(parser.parse_args().folder)
