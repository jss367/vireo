import {button,dialog,failure,modal,node,panel,panelSignal,reopenOnHistoryChange} from './controls.js';
import {formatPredictionConfidence,openPredictionInReview,photoPredictions,request,selectionPredictionRowHtml} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {{scope:Data,ids:number[],signal:AbortSignal,list:HTMLElement,refresh:()=>Promise<void>}} Panel */

// Recheck the exact displayed IDs immediately before a decision. The server
// checks consensus and ownership again under its write lock.
/** @param {Panel} owner @param {string} action @param {number[]} predictions
 * @param {string} species @param {boolean} [all] */
async function decide({scope,ids,signal,list,refresh},action,predictions,species,all=false) {
  if (signal.aborted || list.inert || !species || (!all && !predictions.length)) return;
  list.inert = true;
  try {
    const check = await request('library/resolve',{...scope,selection:ids,check_edits:true},signal);
    if (signal.aborted) return;
    if (!check.editable) throw new Error('These photos are no longer available for editing.');
    const result = await request('predictions/batch-' + action,{
      prediction_ids:predictions,
      ...(action === 'accept' ? {expected_species:species} : {}),
      ...(all ? {photo_ids:ids} : {}),
    });
    document.dispatchEvent(new Event('photo:metadatachanged'));
    const skipped = [
      [result.already_decided,'already decided'],[result.skipped_ambiguous,'need review'],
      [result.skipped_superseded,'reclassified'],[result.skipped_out_of_workspace,'outside this library'],
      [result.skipped_species_drifted,'changed species'],
    ].filter(([count])=>count).map(([count,reason])=>count + ' ' + reason);
    const outcome = action === 'accept' ? 'Accepted ' + result.accepted : 'Rejected ' + result.rejected;
    const status = [outcome,...skipped].join(' · ');
    if (signal.aborted) return window.showToast?.(status,skipped.length ? 'warning' : 'info');
    list.replaceChildren();
    await refresh();
    if (!signal.aborted) {
      const message = node('p',status);
      message.setAttribute('role','status');
      if (!modal.contains(list)) return window.showToast?.(status,skipped.length ? 'warning' : 'info');
      modal.querySelector('[role=status][data-decision]')?.remove();
      message.dataset.decision = '';
      modal.querySelector('h2')?.after(message);
    }
  } finally { list.inert = false; }
}

/** @param {HTMLElement} body @param {Data} scope @param {number} id @param {boolean} editable
 * @param {AbortSignal} signal @param {()=>Promise<void>} refresh */
export async function showPhotoPredictions(body,scope,id,editable,signal,refresh) {
  const list = node('div','','prediction-list');
  body.append(node('h3','Predictions'),list);
  const owner = {scope,ids:[id],signal,list,refresh};
  const data = await request('predictions?photo_ids=' + id,undefined,signal).catch(() => {
    if (!signal.aborted) list.replaceChildren(node('p','Couldn’t load predictions.'),button('Retry predictions',refresh));
    return null;
  });
  if (!data || signal.aborted) return;
  /** @param {boolean} expanded */
  function display(expanded) {
    const result = photoPredictions(data,id,expanded,5);
    list.innerHTML = result.html;
    for (const control of list.querySelectorAll('button')) {
      const action = control.dataset.predictionAction;
      const group = result.groups[Number(control.dataset.predictionGroup)];
      if (action === 'toggle') control.addEventListener('click',()=>display(!expanded));
      else if (action === 'review') control.addEventListener('click',()=>openPredictionInReview(id));
      else if (group && (action === 'accept' || action === 'reject')) {
        control.disabled = !editable;
        control.addEventListener('click',()=>void decide(owner,action,group.ids,group.species).catch(failure));
      }
    }
  }
  display(false);
}

/** @param {number[]} ids @param {AbortSignal} signal */
async function showFrames(ids,signal) {
  const rows = [];
  for (let start=0; start<ids.length; start+=500) {
    const data = await request('photos/by-ids',{photo_ids:ids.slice(start,start+500)},signal);
    rows.push(...data.photos);
  }
  if (signal.aborted) return;
  if (rows.length !== ids.length) throw new Error('Some of these photos are no longer available.');
  dialog.close();
  window.openLightbox(rows[0].id,rows[0].filename,rows,{readOnly:true,readOnlyMessage:'Reviewing predicted photos'});
}

/** @param {Data} scope @param {number[]} ids */
export async function selectionPredictions(scope,ids) {
  panel('Predictions for ' + ids.length + ' selected photos');
  const signal = panelSignal();
  reopenOnHistoryChange(signal, () => selectionPredictions(scope,ids).catch(failure));
  await inlinePredictions(scope,ids,signal,modal);
}

/** @param {Data} scope @param {number[]} ids @param {AbortSignal} signal @param {HTMLElement} container */
export async function inlinePredictions(scope,ids,signal,container) {
  const list = node('div','Loading predictions…','prediction-list');
  container.append(list);
  const owner = {scope,ids,signal,list,refresh:draw};
  async function draw() {
    const check = await request('library/resolve',{...scope,selection:ids,check_edits:true},signal);
    const data = await request('selection/prediction-suggestions',{photo_ids:ids},signal);
    if (signal.aborted) return;
    if (data.selected_count !== ids.length) throw new Error('Selection changed. Reopen predictions.');
    list.replaceChildren();
    if (container !== modal) {
      if (!data.predictions.length) return;
      list.append(node('h3','Predictions'));
    }
    if (!check.editable) list.append(node('p','Read only. Some photos are offline.'));
    if (data.below_threshold_count) list.append(node('p',data.below_threshold_count +
      ' below the relative species score threshold (' + formatPredictionConfidence(data.threshold) + ').'));
    if (!data.predictions.length) list.append(node('p','No pending predictions on the selected photos.'));
    for (const [index,row] of data.predictions.entries()) {
      const group = node('div');
      group.innerHTML = selectionPredictionRowHtml(row,index,ids.length);
      list.append(group);
      for (const control of group.querySelectorAll('button')) {
        const action = control.dataset.selectionAction;
        if (action === 'prediction-show') {
          control.addEventListener('click',()=>void showFrames(row.predicted_photo_ids,signal).catch(failure));
        } else if (action === 'prediction-review') {
          control.addEventListener('click',()=>openPredictionInReview(row.ambiguous_photo_ids[0]));
        } else if (action === 'prediction-accept' || action === 'prediction-accept-all') {
          control.disabled = !check.editable;
          control.addEventListener('click',()=>void decide(owner,'accept',row.acceptable_prediction_ids || [],
            row.species,action === 'prediction-accept-all').catch(failure));
        }
      }
    }
  }
  await draw();
}
