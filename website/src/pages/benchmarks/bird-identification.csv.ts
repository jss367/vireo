import { models, timedCount } from '../../data/bird-identification';

export function GET() {
  const lines = [
    'model,variant,shipped,photos,first,top_five,outside_inat21,outside_first,outside_top_five,timed_crops_per_run,load_ms_1,median_ms_1,p95_ms_1,total_warm_ms_1,load_ms_2,median_ms_2,p95_ms_2,total_warm_ms_2',
    ...models.map(({ name, variant, available, groups, runtime }) => {
      const [all, , outside] = groups;
      return [name, `"${variant}"`, available, all.n, all.first, all.five, outside.n, outside.first,
        outside.five, timedCount, ...runtime.flatMap(run => [run.loadMs, run.medianMs, run.p95Ms, run.totalMs])].join(',');
    }),
  ];
  return new Response(lines.join('\r\n') + '\r\n', { headers: { 'Content-Type': 'text/csv; charset=utf-8' } });
}
