// Reading a saved move rule's criteria.

/**
 * A rule's criteria, or null when the stored text cannot be read. A caller
 * must not treat null as "no criteria": that would match every photo.
 * @param {MoveRule} rule @returns {MoveCriteria | null}
 */
export function readRuleCriteria(rule) {
  if (!rule.criteria) return {};
  try {
    /** @type {unknown} */
    var parsed = typeof rule.criteria === 'string' ? JSON.parse(rule.criteria) : rule.criteria;
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? /** @type {MoveCriteria} */ (parsed) : null;
  } catch (e) {
    return null;
  }
}
