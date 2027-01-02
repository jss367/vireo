// Says what happened to the jobs the user asked Vireo to resume after it
// restarted for an update. The backend starts them again right after launch
// and keeps the outcomes until one page has shown them. Each message stays in
// the bell's history and links to the job it is about.
import { safeFetch, showToast } from './navbar-shared-helpers.js';

const POLL_MS = 2000;
/** Starting a job takes seconds. Stop asking if Vireo never reports back. */
const MAX_POLLS = 60;

/**
 * @typedef {{id: string, name: string, resume?: string, outcome?: string, job_id?: string, error?: string}} ResumedJob
 * @typedef {{pending: boolean, jobs: ResumedJob[]}} ResumeReport
 */

/** One message per job. A job that finished before the restart needs none.
 * @param {ResumedJob[]} jobs */
export function resumeMessages(jobs) {
  return jobs.filter(job => job.outcome === 'started' || job.outcome === 'failed').map(job => {
    if (job.outcome === 'failed') {
      return {
        type: 'warning', jobId: job.id,
        text: "Vireo couldn't resume " + job.name + ' after restarting. '
          + (job.error || 'Open the job for its options.'),
      };
    }
    return {
      type: 'info', jobId: job.job_id || job.id,
      text: job.resume === 'restart'
        ? 'Vireo restarted and started ' + job.name + ' over.'
        : 'Vireo restarted and resumed ' + job.name + '. Its progress counts start over, and saved results are reused.',
    };
  });
}

export async function showResumedJobs() {
  for (let poll = 0; poll < MAX_POLLS; poll++) {
    /** @type {ResumeReport} */
    const report = await safeFetch('/api/update-resume', {}, {toast: false});
    if (!report.pending) {
      if (!report.jobs.length) return;
      // Only one window gets to show the report.
      /** @type {{claimed: boolean}} */
      const answer = await safeFetch('/api/update-resume/acknowledge', {method: 'POST'}, {toast: false});
      if (!answer.claimed) return;
      resumeMessages(report.jobs).forEach(message => {
        showToast(message.text, message.type, {jobId: message.jobId});
      });
      return;
    }
    await new Promise(resolve => { setTimeout(resolve, POLL_MS); });
  }
}

showResumedJobs().catch(error => {
  // The report stays on the server, so the next page load shows it.
  console.debug('Could not read the jobs resumed after the update:', error);
});
