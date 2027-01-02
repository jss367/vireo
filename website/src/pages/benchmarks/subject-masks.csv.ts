import { backgroundPoints, checkedPhotos, models, subjectPoints, timedPhotos } from '../../data/subject-masks';

export function GET() {
  const lines = [
    'model,timed_photos,median_seconds_per_mask,total_seconds,peak_process_mib,checked_photos,subject_points,correct_subject_points,background_points,correct_background_points',
    ...models.map(model => [
      model.name, timedPhotos, model.medianSeconds, model.totalSeconds, model.peakMiB,
      checkedPhotos, subjectPoints, model.correctSubject, backgroundPoints, model.correctBackground,
    ].join(',')),
  ];
  return new Response(lines.join('\r\n') + '\r\n', { headers: { 'Content-Type': 'text/csv; charset=utf-8' } });
}
