// Publish aggregate counts only. The private sample stays with the photographer.
import timings from './bird-runtime.json';

export const sample = { all: 259, outside: 13 };
export const vote = { disagreements: 56, switched: 13, gained: 11, lost: 1 };

const results = [
  {
    name: 'iNat21', variant: 'EVA-02 Large', available: true,
    url: 'https://huggingface.co/timm/eva02_large_patch14_clip_336.merged2b_ft_inat21',
    first: 215, five: 230, outside: { first: 0, five: 0 },
    runtime: timings.models['timm-inat21-eva02-l'],
  },
  {
    name: 'BioCLIP 2.5', variant: 'Tree of Life', available: true,
    url: 'https://huggingface.co/imageomics/bioclip-2.5-vith14',
    first: 214, five: 234, outside: { first: 8, five: 11 },
    runtime: timings.models['bioclip-2.5-vith14'],
  },
  {
    name: 'PlumaDINO', variant: 'ViT-S+/16', available: false,
    url: 'https://huggingface.co/yxsi/PlumaDINO-vits16plus/tree/58a10edb443033a5a9d41d5bc3aba6a60af4aacd',
    first: 211, five: 237, outside: { first: 11, five: 13 },
    runtime: timings.models['PlumaDINO-vits16plus'],
  },
  {
    name: 'PlumaNet-Q', variant: 'Micro, 8-bit', available: false,
    url: 'https://huggingface.co/yxsi/PlumaNet-Q-micro/tree/d9060833b68d9b03245c6febd6c262746779b84e',
    first: 184, five: 219, outside: { first: 11, five: 13 },
    runtime: timings.models['PlumaNet-Q-micro'],
  },
];

export const timedCount = timings.sampleSize;
export const models = results.map(model => {
  const groups = [
    { n: sample.all, first: model.first, five: model.five },
    { n: sample.all - sample.outside, first: model.first - model.outside.first, five: model.five - model.outside.five },
    { n: sample.outside, ...model.outside },
  ];
  for (const { n, first, five } of groups) {
    if (![n, first, five].every(Number.isInteger) || n <= 0 || first < 0 || first > five || five > n) {
      throw new Error(`Invalid match counts for ${model.name}`);
    }
  }
  if (model.runtime.length !== 2 || !Number.isInteger(timedCount) || timedCount < 1 || timedCount > sample.all) {
    throw new Error(`Invalid timing sample for ${model.name}`);
  }
  for (const { medianMs, p95Ms, totalMs, loadMs } of model.runtime) {
    if (![medianMs, p95Ms, totalMs, loadMs].every(x => Number.isFinite(x) && x > 0)
        || medianMs > p95Ms || p95Ms > totalMs) {
      throw new Error(`Invalid runtime for ${model.name}`);
    }
  }
  return { ...model, groups };
});
