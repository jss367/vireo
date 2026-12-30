// Check dynamic messages too. Template labels and Help are covered in test_product_terminology.py.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import {fileURLToPath} from 'node:url';
import {tokenizer} from 'acorn';

const root = fileURLToPath(new URL('../../', import.meta.url));
const staticDir = path.join(root, 'vireo/static');
const recovery = path.join(root, 'src-tauri/recovery/recovery.js');

/** Every string and template piece of the app's own scripts, with where it is. */
function* messages() {
  const files = fs.readdirSync(staticDir, {recursive: true})
    .filter(name => name.endsWith('.js') && !name.endsWith('.min.js') && !name.split(path.sep).includes('vendor'))
    .map(name => path.join(staticDir, name));
  for (const file of [...files, recovery]) {
    const source = fs.readFileSync(file, 'utf8');
    for (const token of tokenizer(source, {ecmaVersion: 'latest', sourceType: 'module', locations: true})) {
      if (!['string', 'template'].includes(token.type.label)) continue;
      yield {file, text: token.value, where: path.relative(root, file) + ':' + token.loc.start.line + ' ' + token.value};
    }
  }
}

test('app messages use library and Process terminology', () => {
  const found = [];
  for (const {file, text, where} of messages()) {
    if (file === recovery && text === ' earlier workspaces') continue;
    // Exclude API values, selectors, URL paths, config keys and hyphenated class names.
    if (['workspace', 'workspaces', 'pipeline', 'pipeline.'].includes(text)) continue;
    const copy = text.replace(/\b(?:class|value)="[^"]*"/g, '');
    if (/(?<![-/.])\b(?:workspaces?|pipelines?)\b(?![-/]|\.\w)/i.test(copy)) found.push(where);
  }
  assert.deepEqual(found, []);
});

test('app messages call a folder Vireo cannot reach offline', () => {
  const found = [];
  for (const {text, where} of messages()) {
    // A reply that lacks its folder list, which is no folder's state.
    if (text === 'Missing folder list') continue;
    if (/\bunreachable\b|\bmissing folders?\b/i.test(text)) found.push(where);
  }
  assert.deepEqual(found, []);
});
