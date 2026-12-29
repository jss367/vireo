/* Compile photo search text to the shared filter rule tree. */
(function (root) {
  'use strict';

  // Only unquoted terms interpret stars. Pass a literal value to the
  // rule engine, so a saved search never needs to be parsed a second time.
  /** @param {string} field @param {string} value @returns {SearchRule} */
  function wordRule(field, value) {
    if (!value.includes('*')) return { field, op: 'word', value };
    const wildcard = /^(\*)?([^*]+)\*$/.exec(value);
    if (!wildcard?.[2]) throw new Error('Use tern* for a word prefix or *tern* for a partial match. Quote literal stars.');
    return { field, op: wildcard[1] ? 'contains' : 'word_prefix', value: wildcard[2] };
  }

  // ``options.field`` picks what each term matches: 'metadata' (default,
  // every searchable value) or 'keyword' (keyword names only).
  /** @param {string} text @param {{field?: string}} [options] @returns {SearchRule} */
  function parse(text, options) {
    const field = (options && options.field) || 'metadata';
    if (text.length > 4096) throw new Error('Search is limited to 4,096 characters.');
    /** @type {{kind: string, value?: string, quoted?: boolean}[]} */
    const tokens = [];
    let i = 0;
    while (i < text.length) {
      if (/\s/.test(text.charAt(i))) { i++; continue; }
      if ('()'.includes(text.charAt(i))) { tokens.push({ kind: text.charAt(i++) }); continue; }
      if (text.charAt(i) === '"') {
        i++;
        let value = '';
        while (i < text.length && text.charAt(i) !== '"') {
          // Only quote/backslash escapes are special, preserving file paths.
          if (text.charAt(i) === '\\' && ['"', '\\'].includes(text.charAt(i + 1))) i++;
          value += text.charAt(i++);
        }
        if (i === text.length) throw new Error('Close the quoted phrase with a double quote.');
        i++;
        if (!value.trim()) throw new Error('Quoted phrases cannot be empty.');
        tokens.push({ kind: 'term', value, quoted: true });
      } else {
        const start = i;
        while (i < text.length && !/[\s()"]/.test(text.charAt(i))) i++;
        const value = text.slice(start, i);
        tokens.push({ kind: ['AND', 'OR', 'NOT'].includes(value) ? value : 'term', value });
      }
      if (tokens.length > 128) throw new Error('Search is too complex; use fewer words or groups.');
    }
    let pos = 0;
    const peek = () => tokens[pos]?.kind || '';
    /** @param {string} mode @param {SearchRule[]} rules @returns {SearchRule} */
    const group = (mode, rules) => rules.length === 1 && rules[0] ? rules[0] : { mode, rules };
    /** @param {number} depth @returns {SearchRule} */
    function unary(depth) {
      if (depth > 16) throw new Error('Search parentheses or NOT operators are nested too deeply.');
      if (peek() === 'NOT') {
        pos++;
        return { mode: 'none', rules: [unary(depth + 1)] };
      }
      if (peek() === '(') {
        pos++;
        const node = disjunction(depth + 1);
        if (peek() !== ')') throw new Error('Close the search group with a parenthesis.');
        pos++;
        return node;
      }
      if (peek() !== 'term') throw new Error('Expected a word or quoted phrase.');
      const term = tokens[pos++];
      if (!term || term.value === undefined) throw new Error('Expected a word or quoted phrase.');
      return term.quoted ? { field, op: 'phrase', value: term.value } : wordRule(field, term.value);
    }
    /** @param {number} depth @returns {SearchRule} */
    function conjunction(depth) {
      const rules = [unary(depth)];
      while (peek() && !['OR', ')'].includes(peek())) {
        if (peek() === 'AND') pos++;
        rules.push(unary(depth));
      }
      return group('all', rules);
    }
    /** @param {number} depth @returns {SearchRule} */
    function disjunction(depth) {
      const rules = [conjunction(depth)];
      while (peek() === 'OR') {
        pos++;
        rules.push(conjunction(depth));
      }
      return group('any', rules);
    }
    if (!tokens.length) return { mode: 'all', rules: [] };
    const result = disjunction(0);
    if (pos !== tokens.length) throw new Error('Unexpected closing parenthesis.');
    return result;
  }

  root.VireoSearch = { parse };
  if (typeof module !== 'undefined' && module.exports) module.exports = { parse };
})(typeof window !== 'undefined' ? window : globalThis);
