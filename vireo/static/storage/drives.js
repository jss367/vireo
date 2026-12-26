import { storageFormatBytes as bytes } from './format.js';

const groups = [
  {title:'Photos', match:/originals/i, note:'Local files may be the only copies. Verify transfers before releasing anything.'},
  {title:'Catalog & edits', match:/database|catalog|editing masks|external editor/i,
    action:{label:'Back up the catalog', href:'/settings#catalogBackupsSection'}, note:'Keep these files in your backup, including edits made outside Vireo.'},
  {title:'Browsing', match:/thumbnails|previews|working copies|renders/i, note:'Rebuilding images requires access to the originals.'},
  {title:'AI models', match:/models|hugging face|identification data/i,
    action:{label:'Manage models', href:'/settings#manage-models'}, note:'Downloads may need an internet connection. Back up custom weights.'},
  {title:'Processing', match:/masks|results|embeddings|species/i, note:'Recomputing analysis takes time. Preserve saved results and active masks.'},
  {title:'Other', match:/.*/, note:'Inspect individual files before removing anything.'},
];

// A drive can hold several kinds of originals. Only cached copies can be
// released here. Imports and managed copies have different recovery paths.
/** @param {DriveItem[]} rows @param {{label:string, href:string}} [action] */
function driveActions(rows, action) {
  const actions = document.createElement('div');
  actions.className = 'storage-actions';
  /** @param {string} label @param {string} href */
  function link(label, href) {
    const a = document.createElement('a');
    a.textContent = label;
    a.href = href;
    actions.append(a);
  }
  if (action) link(action.label, action.href);
  const names = new Set(rows.map(row => row.name));
  if (names.has('Offline Originals')) link('Review cached originals', '#releaseLocalOriginalsBtn');
  if (names.has('Managed local originals')) link('Manage local copies', '/library-tools#work-locally');
  if (names.has('Local import originals')) {
    const button = document.createElement('button');
    button.className = 'btn-secondary';
    button.type = 'button';
    button.textContent = 'Inspect local imports';
    button.dataset.storageReview = 'Local import originals';
    actions.append(button);
  }
  if (names.has('Working Copies')) link('Adjust storage limit', '#cfgWorkingCopyCacheMaxGb');
  if (names.has('Thumbnails') || names.has('Previews')) link('Review cleanup', '#clearSafeCachesBtn');
  if (names.has('Subject masks')) link('Review masks', '#masksCard');
  if (names.has('Label Embeddings')) link('Review embeddings', '#matrixContent');
  if (names.has('Species lists')) link('Manage species lists', '/settings?category=identification#labelsContent');
  if (!actions.childElementCount) link('Inspect files', '#storageBreakdown');
  return actions;
}

/** @param {StorageVolume[]} volumes */
export function renderDrives(volumes) {
  const container = document.getElementById('driveUsage');
  if (!container) return;
  container.replaceChildren();
  for (const volume of volumes) {
    const items = volume.items || [];
    const sum = items.reduce((n,x) => n+x.size,0);
    const title = document.createElement('h2');
    title.textContent = (volume.name || 'Drive')+' · '+bytes(sum)+' in Vireo';
    const info = document.createElement('span');
    info.textContent = volume.free == null ? 'Free space unknown' : bytes(volume.free)+' free of '+bytes(volume.capacity);
    title.append(info);
    const bar = document.createElement('div');
    bar.className = 'drive-bar';
    bar.setAttribute('aria-hidden','true');
    container.append(title,bar);
    groups.forEach((group,index) => {
      const rows = items.filter(item => groups.find(g=>g.match.test(item.name))===group);
      if (!rows.length) return;
      const size = rows.reduce((n,x)=>n+x.size,0);
      const segment = document.createElement('i');
      segment.className = 'drive-color-'+index;
      segment.style.flexGrow = String(size);
      bar.append(segment);
      const details = document.createElement('details');
      const summary = document.createElement('summary');
      const amount = document.createElement('strong');
      amount.textContent = bytes(size);
      const dot = document.createElement('i');
      dot.className = segment.className;
      summary.append(dot,group.title,amount);
      const note = document.createElement('p');
      note.textContent = group.note;
      details.append(summary,note);
      for (const row of rows) {
        const line = document.createElement('code');
        line.textContent = row.name+' · '+bytes(row.size)+' · '+row.path;
        details.append(line);
      }
      details.append(driveActions(rows, group.action));
      container.append(details);
    });
  }
}
