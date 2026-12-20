/* An inspector edits one region at a time. Picking another candidate only
 * changes the draft. Each write requires its own explicit action. */
import { safeFetch } from '../navbar-shared-helpers.js';

/** @param {HTMLInputElement} input @param {HTMLDataListElement} options @param {string[]} suggestions */
export function bindSpeciesSearch(input, options, suggestions) {
  let timer = 0;
  /** @param {string[]} names */
  function offer(names) {
    options.replaceChildren(...Array.from(new Set(names), name => new Option(name, name)));
  }
  offer(suggestions);
  input.oninput = () => {
    clearTimeout(timer);
    const query = input.value.trim();
    if (query.length < 2) return offer(suggestions);
    timer = window.setTimeout(async () => {
      if (!input.isConnected) return;
      try {
        /** @type {string[]} */ const names = await safeFetch('/api/species/search?q=' + encodeURIComponent(query), {}, {toast: false});
        if (input.isConnected && input.value.trim() === query) offer([...suggestions, ...names]);
      } catch { /* The user can still type a species. */ }
    }, 180);
  };
}

let nextList = 0;

/** @template {keyof HTMLElementTagNameMap} K
 * @param {K} tag @param {string} [text] @param {string} [style] */
export function element(tag, text = '', style = '') {
  const node = document.createElement(tag);
  node.textContent = text;
  node.className = style;
  return node;
}

const icons = {
  suggestion: 'M10 4Q10 13 2 13Q10 13 10 22Q10 13 18 13Q10 13 10 4ZM19 2V8M16 5H22',
  models: 'M2 7L12 2L22 7L12 12ZM2 12L12 17L22 12M2 17L12 22L22 17',
  location: 'M20 10Q20 15 12 22Q4 15 4 10A8 8 0 1 1 20 10ZM15 10A3 3 0 1 1 9 10A3 3 0 1 1 15 10',
  search: 'M17 10A7 7 0 1 1 3 10A7 7 0 1 1 17 10ZM15 15L21 21',
  confirm: 'M4 12L10 18L21 6',
};

/** @param {keyof typeof icons} name */
function icon(name) {
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('class', 'lb-icon');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('aria-hidden', 'true');
  const path = document.createElementNS(svg.namespaceURI, 'path');
  path.setAttribute('d', icons[name]);
  svg.append(path);
  return svg;
}

/** @param {string} label @param {() => void} click @param {string} [style] */
export function action(label, click, style = '') {
  const button = element('button', label, style);
  button.type = 'button';
  button.addEventListener('click', click);
  return button;
}

/** @param {InspectorSubject} row @param {NavSubjectPrediction[]} guesses */
export function describe(row, guesses) {
  switch (row.status) {
    case 'confirmed': return {status: 'Confirmed', name: row.species || ''};
    case 'tentative': return {status: 'Tentative', name: row.details.candidates?.join(' or ') || ''};
    case 'unknown': return {status: 'Reviewed', name: 'Unknown'};
    default: return {status: guesses.length ? 'Suggested' : 'Unreviewed', name: guesses[0]?.species || 'Unidentified'};
  }
}

/** @param {'models' | 'location'} kind @param {string} heading @param {string[]} lines */
function disclosure(kind, heading, lines) {
  const group = element('details');
  const summary = element('summary', heading);
  summary.prepend(icon(kind));
  group.append(summary);
  for (const line of lines) if (line) group.append(element('p', line));
  return group;
}

/** @param {HTMLElement} body @param {NavSubjectPrediction[]} guesses
 * @param {NavReviewPrediction[]} reviews @param {string} species */
function evidence(body, guesses, reviews, species) {
  const guess = guesses.find(g => g.species === species);
  const info = reviews.find(r => r.id === guess?.id)?.evidence;
  const region = info || reviews[0]?.evidence;
  if (!guesses.length) return;
  const rows = region?.model_candidates || [];
  const heading = region?.disagreement ? 'Models disagree' : rows.length > 1 ? 'Models agree' : 'Model evidence';
  const lines = rows.length ? rows.map(r =>
    r.model + ' · ' + r.species + ' · ' + r.relative_score.toFixed(2) +
    (r.geography?.summary ? ' · ' + r.geography.summary : ''))
    : guesses.map(g => g.classifier_model + ' · ' + g.species + ' · ' + g.confidence.toFixed(2));
  const models = disclosure('models', heading, [...lines, 'Relative scores within each model’s list. These scores do not measure certainty.']);
  body.append(models);
  if (species && rows.length && !rows.some(r => r.species === species)) {
    body.append(element('p', 'Top model suggestion · ' + guesses[0]?.species));
  }
  if (region?.disagreement) {
    models.className = 'id-warning';
    const other = rows.find(r => r.species !== species);
    if (other) body.append(element('p', other.model + ' suggests ' + other.species + '.'));
  }
  if (region?.background?.state === 'background') body.append(element('p', region.background.explanation, 'id-warning'));
  if (['not_enough_evidence', 'invalid_subject'].includes(region?.subject.decision || '')) {
    body.append(element('p', 'This region was deferred in Review. Check it before confirming.', 'id-warning'));
  }
  const local = info?.geography;
  if (local) {
    const title = local.state === 'recorded_nearby' ? 'Recorded nearby' :
      local.state === 'not_recorded_nearby' ? 'No nearby records' : 'Nearby records unavailable';
    body.append(disclosure('location', title, [local.explanation, info?.location_comparison?.sentence || '']));
  }
  if (guess?.location_pick) body.append(element('p', guess.location_pick));
}

/** @param {string} value @param {string} label @param {string[]} guesses */
function speciesField(value, label, guesses) {
  const field = element('div', '', 'id-field');
  const input = element('input');
  input.setAttribute('aria-label', label);
  input.placeholder = label;
  input.autocomplete = 'off';
  input.value = value;
  input.maxLength = 200;
  const list = element('datalist');
  list.id = 'id-options-' + ++nextList;
  input.setAttribute('list', list.id);
  bindSpeciesSearch(input, list, guesses);
  field.append(input, list);
  return {field, input};
}

/** @param {string} text @param {string | undefined} value @param {number} limit */
function note(text, value, limit) {
  const label = element('label', text);
  const input = element('textarea');
  input.rows = 2;
  input.maxLength = limit;
  input.value = value || '';
  label.append(input);
  return {label, input};
}

export class DecisionView {
  body = element('div', '', 'id-decision');
  selected = '';
  editing = false;

  /** @param {InspectorSubject} row @param {NavSubjectPrediction[]} guesses
   * @param {NavReviewPrediction[]} reviews @param {boolean} writable
   * @param {(decision: InspectorDecision) => void} save */
  constructor(row, guesses, reviews, writable, save) {
    this.row = row;
    this.guesses = guesses;
    this.reviews = reviews;
    this.writable = writable;
    this.save = save;
    this.names = [...new Set([...(row.details.candidates || []), ...guesses.map(g => g.species)])];
    this.overview();
  }

  /** @param {string} name */
  choose(name) {
    this.selected = name;
    this.editing = true;
    this.overview();
    /** @type {HTMLButtonElement | null} */ (this.body.querySelector('button.id-primary'))?.focus({preventScroll: true});
  }

  overview() {
    const {body, row, guesses} = this;
    const saved = row.status !== 'unreviewed' && !this.editing;
    const summary = describe(row, guesses);
    const name = saved ? summary.name : this.selected || guesses[0]?.species || '';
    const status = saved ? summary.status : this.selected ? 'Your selection' : name ? 'Suggested by Vireo' : 'No suggestion';
    const label = element('div', status, 'id-status');
    label.dataset.status = saved ? row.status : 'draft';
    if (!saved && !this.selected && name) label.prepend(icon('suggestion'));
    if (saved && row.status === 'confirmed') label.prepend(icon('confirm'));
    body.replaceChildren(label, element('h2', name || 'Unidentified'));
    const scientific = guesses.find(g => g.species === name)?.scientific_name;
    if (scientific && scientific !== name) body.append(element('em', scientific));
    if (saved) {
      const source = row.details.provenance;
      if (source?.reviewer) body.append(element('p', 'Reviewed by ' + source.reviewer));
      if (source?.reason) body.append(element('p', source.reason));
      if (row.details.missing_evidence) body.append(element('p', 'Still needed · ' + row.details.missing_evidence));
      if (row.status === 'unknown') body.append(element('p', 'Reviewed without assigning a species.'));
    }
    evidence(body, guesses, this.reviews, name);
    if (!this.writable) return;
    if (saved) {
      const change = row.status === 'tentative' ? 'Resolve or edit' : row.status === 'confirmed' ? 'Change ID' : 'Revisit';
      body.append(action(change, () => this.choose(row.species || this.names[0] || ''), 'id-wide'));
      body.append(action('Clear decision', () => this.clear(), 'id-link'));
      return;
    }
    if (row.status !== 'unreviewed') {
      body.append(element('p', 'Saving replaces this subject’s ' + row.status + ' decision.', 'id-warning'));
    }
    const alternatives = this.names.filter(n => n !== name);
    const choices = element('div', '', 'id-choices');
    if (alternatives.length) choices.append(element('strong', 'Other possibilities'));
    for (const candidate of alternatives.slice(0, 3)) {
      choices.append(action(candidate, () => this.choose(candidate), 'id-alternative'));
    }
    const search = action('Find another species', () => this.search(), 'id-search');
    search.prepend(icon('search'));
    choices.append(search);
    body.append(choices);
    if (name) {
      const confirm = action('Confirm ID', () => this.save({status: 'confirmed', species: name}), 'id-primary');
      confirm.prepend(icon('confirm'));
      body.append(confirm);
    }
    const options = element('div', '', 'id-actions');
    options.append(action('Save possibilities', () => this.tentative(name)),
      action('Leave unknown', () => this.save({status: 'unknown'})));
    body.append(options);
    if (this.editing) body.append(action('Cancel', () => {
      this.selected = '';
      this.editing = false;
      this.overview();
    }, 'id-link'));
  }

  clear() {
    this.body.replaceChildren(element('h2', 'Clear this decision?'),
      element('p', 'This removes the saved identification for this subject. Species still confirmed on other subjects stay on the photo.'),
      action('Clear decision', () => this.save({status: 'unreviewed'}), 'id-wide'),
      action('Cancel', () => this.overview(), 'id-link'));
  }

  search() {
    const {field, input} = speciesField('', 'Species name', this.names);
    input.required = true;
    input.addEventListener('input', () => {
      input.setCustomValidity(input.value.trim().toLowerCase() === 'unknown' ? 'Use Leave unknown to record this decision.' : '');
    });
    const form = element('form');
    form.append(element('h2', 'Find another species'), field,
      element('button', 'Use this name', 'id-primary'), action('Cancel', () => this.overview(), 'id-link'));
    form.addEventListener('submit', event => {
      event.preventDefault();
      const name = input.value.trim();
      const match = this.guesses.find(g => g.scientific_name?.toLowerCase() === name.toLowerCase());
      if (name) this.choose(match?.species || name);
    });
    this.body.replaceChildren(form);
    input.focus();
  }

  /** @param {string} name */
  tentative(name) {
    const form = element('form');
    const fields = element('div', '', 'id-fields');
    const names = this.row.details.candidates || this.names.slice(0, 2);
    const initial = [...new Set([name, ...names].filter(Boolean))];
    // Never drop an existing candidate to make room for a new selection.
    if (initial.length > 20) initial.shift();
    const add = action('+ Add a possibility', () => append('').focus(), 'id-link');
    /** @param {string} value */
    const append = value => {
      const {field, input} = speciesField(value, 'Possible species', this.names);
      const remove = action('×', () => {
        field.remove();
        add.disabled = false;
      });
      remove.setAttribute('aria-label', 'Remove possibility');
      field.append(remove);
      fields.append(field);
      add.disabled = fields.childElementCount >= 20;
      return input;
    };
    initial.forEach(append);
    while (fields.childElementCount < 2) append('');
    const reason = note('Why are you unsure?', this.row.details.provenance?.reason, 4000);
    const missing = note('What would help?', this.row.details.missing_evidence, 2000);
    const error = element('p', '', 'id-warning');
    error.setAttribute('role', 'alert');
    form.append(element('h2', 'Save possibilities'), element('p', 'These names won’t count as confirmed.'),
      fields, add, reason.label, missing.label, error,
      element('button', 'Save as tentative', 'id-primary'), action('Cancel', () => this.overview(), 'id-link'));
    form.addEventListener('submit', event => {
      event.preventDefault();
      const candidates = Array.from(fields.querySelectorAll('input'), input => input.value.trim()).filter(Boolean);
      if (!candidates.length) { error.textContent = 'Add at least one species.'; return; }
      this.save({status: 'tentative', candidates, reason: reason.input.value, missing_evidence: missing.input.value});
    });
    this.body.replaceChildren(form);
    fields.querySelector('input')?.focus();
  }
}
