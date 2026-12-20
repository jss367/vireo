import { storageFormatBytes as bytes } from './format.js';

const actions = [
  ['Manage local photos','/browse'],['Back up the catalog','/settings#catalogBackupsSection'],
  ['Review cleanup','#clearSafeCachesBtn'],['Manage models','/settings#manage-models'],
  ['Review masks','#masksCard'],['Inspect files','#storageBreakdown'],
];
const groups = [
  {title:'Photos', match:/originals/i, note:'Local files may be the only copies. Verify transfers before releasing anything.'},
  {title:'Catalog & edits', match:/database|catalog|editing masks|external editor/i, note:'Keep these files in your backup, including edits made outside Vireo.'},
  {title:'Browsing', match:/thumbnails|previews|working copies|renders/i, note:'Rebuilding images requires access to the originals.'},
  {title:'AI models', match:/models|hugging face|identification data/i, note:'Downloads may need an internet connection. Back up custom weights.'},
  {title:'Processing', match:/masks|results|embeddings|species/i, note:'Recomputing analysis takes time. Preserve saved results and active masks.'},
  {title:'Other', match:/.*/, note:'Inspect individual files before removing anything.'},
];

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
      const action = actions[index];
      if (action) {
        const link = document.createElement('a');
        link.textContent = action[0] || '';
        link.href = action[1] || '';
        details.append(link);
      }
      container.append(details);
    });
  }
}
