import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import vm from 'node:vm';
import {moduleAsScript} from './module-source.mjs';

test('species evidence explains aliases and escapes names', () => {
  const nodes = [];
  const container = {innerHTML: '', appendChild(node) { nodes.push(node); }};
  const ctx = vm.createContext({
    document: {
      getElementById: () => container,
      createElement: () => ({style: {}, children: [], appendChild(node) { this.children.push(node); }}),
    },
    escapeHtml: text => String(text).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;'),
    _rememberKeywordNames() {}, bindBrowseMarkup() {},
  });
  ctx.window = ctx;
  vm.runInContext(moduleAsScript(readFileSync('vireo/static/species-evidence/forms.js', 'utf8')), ctx);
  vm.runInContext('evidenceForm = () => ({form: true})', ctx);
  const names = {display_name: 'European Starling', synonyms: ['Common starling', '<alias>'],
    taxon_id: 6424, scientific_name: 'Sturnus vulgaris'};
  ctx.renderSpeciesProvenance({id: 1,
    keywords: [{id: 1194, name: 'European starling', type: 'taxonomy', ...names}],
    species_assignments: [{keyword_id: 1194, species: 'European starling', method: 'direct_visual', ...names}],
  },container);
  const visible = 'European Starling (also known as Common starling, &lt;alias&gt;)';
  assert.equal(nodes.length, 1, 'one evidence panel, not an assignment per synonym');
  assert.ok(nodes[0].innerHTML.includes(visible));
  assert.equal(nodes[0].children[0].children[0].textContent, 'Taxon: Sturnus vulgaris (catalog ID 6424)');
  assert.equal(ctx.speciesDisplayLabel({}, 'Unresolved bird'), 'Unresolved bird');
});
