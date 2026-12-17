// The job card's compact estimates. Every page following the job event stream
// formats them the same way, so they live in the shared vireo-eta.js and are
// reached through shared.js like the page's other shared code.

export { estimatedDuration, estimateRange, phaseEstimate } from './shared.js';
