// One warm-up image per model, excluded from all timings.
export const timedPhotos = 20;
export const checkedPhotos = 18;
export const subjectPoints = 72;
export const backgroundPoints = 36;

const small = {
  name: 'SAM 2 Small', medianSeconds: 1.052, totalSeconds: 21.179, peakMiB: 2064,
  correctSubject: 72, correctBackground: 33,
};
export const large = {
  name: 'SAM 2 Large', medianSeconds: 3.737, totalSeconds: 77.095, peakMiB: 4501,
  correctSubject: 72, correctBackground: 33,
};
export const tracker = {
  name: 'SAM 3 Tracker', medianSeconds: 9.068, totalSeconds: 185.580, peakMiB: 4298,
  correctSubject: 68, correctBackground: 33,
};
export const models = [small, large, tracker];
