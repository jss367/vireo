import { models, timedCount } from '../../data/bird-identification';

export function GET() {
  // Keep the original exact-match columns and their order for existing CSV readers.
  const lines = [
    [
      'model,variant,shipped,photos,first,top_five,outside_inat21,outside_first,outside_top_five,timed_crops_per_run',
      'load_ms_1,median_ms_1,p95_ms_1,total_warm_ms_1,load_ms_2,median_ms_2,p95_ms_2,total_warm_ms_2',
      'adjusted_first,adjusted_top_five,listed_photos,listed_first,listed_top_five',
      'split_photos,split_first,split_top_five,missing_photos,missing_first,missing_top_five',
    ].join(','),
    ...models.map(({ name, variant, available, exact, groups, runtime }) => {
      const { all, listed, splits, missing } = groups;
      return [
        name, `"${variant}"`, available, all.n, exact.first, exact.five,
        splits.n + missing.n, exact.first - listed.first, exact.five - listed.five,
        timedCount, ...runtime.flatMap(run => [run.loadMs, run.medianMs, run.p95Ms, run.totalMs]),
        all.first, all.five, listed.n, listed.first, listed.five,
        splits.n, splits.first, splits.five, missing.n, missing.first, missing.five,
      ].join(',');
    }),
  ];
  return new Response(lines.join('\r\n') + '\r\n', { headers: { 'Content-Type': 'text/csv; charset=utf-8' } });
}
