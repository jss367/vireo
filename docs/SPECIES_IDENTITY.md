# Species identity and naming

Vireo retains the text used as a classifier prompt separately from the species
identity used for comparison and display. Two common names can refer to one
species, and the same common name can appear on different taxa.

Regional label downloads store the iNaturalist taxon ID, scientific name, and
rank in the label set's JSON metadata. The text file remains a list of prompts.
The metadata includes a digest of that text, so editing a prompt cannot silently
attach another label's old identity. Legacy text files continue to work without
source metadata. Conflicting source identities for the same prompt stop model
construction with a request to use distinct scientific names.
When merged label sets use two names for the same source taxon, Vireo keeps one
deterministically chosen prompt so the classifier does not split that species'
probability between duplicate classes.

Source taxon IDs are persisted in `predictions.source_taxon_id` and carried in
portable classifier artifacts. These are iNaturalist IDs, not local `taxa.id`
values. The original prediction text and confidence remain available. The shared
resolver uses explicit source identity first, model-native scientific names next,
and unambiguous taxonomy lookup for legacy common-name labels. Unresolved names
retain their text. Hybrids are not merged into either parent species.

A species list is classified without its crosses between two species (`Common
Black × Red-shouldered Hawk`): `labels.is_hybrid_cross` keeps them out when a
list is fetched for classification and when a saved list is loaded, because such a prompt embeds
between its parents and wins on crops that show neither clearly. A hybrid taxon
with a name of its own (`Acer × freemanii`) stays. Settings reports how many
crosses a list holds. Saved sources retain the omitted prompts and their taxon
identities; species autocomplete still offers them for tagging by
hand, and predictions already stored under a cross keep their text. Removing
the crosses changes the list's fingerprint, so photos classified against the
longer list count as not yet classified against the current one.

Pipeline feature loading, cached Process Review names, culling, classifier burst
comparison, and ID Conflicts use this resolution. Cached names are refreshed on
read without rewriting confirmed keywords. Grouping fingerprints change when
resolution rules change, so an old encounter arrangement is marked outdated;
regrouping recomputes membership without rerunning image classification.

## Maintaining species names and groups

Use `vireo/data/common_name_corrections.json` for verified errors in a common
name's assignment. Each record lists the affected spellings, the intended
iNaturalist taxon ID, scientific name, preferred common name, rank, reason,
and supporting links. Include the preferred spelling in `names` when it also
needs correction. Check every spelling before adding it. Vireo applies each
one to matching historical predictions as described below.

Vireo normalizes each spelling like a keyword and rejects duplicate lookup
keys. The normalized keys and identity fields determine when to rerun repairs
and invalidate cached classifications. Editing the reason or source links
alone leaves both unchanged. Scientific name changes between names for the
same taxon belong in the separate scientific synonym map.

The regional label picker uses `vireo/data/taxon_groups.json` for its
iNaturalist groups. Taxonomy imports use `vireo/data/informal_groups.json`
to link photographer-friendly groups such as Raptors to orders and families.

## Repair on upgrade

The upgrade includes a narrowly scoped correction for the old taxonomy mapping
from “Red-crowned Amazon” to *Amazona rhodocorytha*. The intended species is
*Amazona viridigenalis*, also called Red-crowned Parrot. The evidence is
[Cornell's species account](https://birdnet.cornell.edu/taxonomy/species/Amazona%20viridigenalis)
and iNaturalist taxon 18976.

On the first normal database initialization after upgrade, Vireo repairs matching
legacy custom-label BioCLIP predictions. It preserves prediction IDs, raw labels,
confidence, and the library's review decisions. Fixed-head outputs,
source-backed predictions, hybrids, and other ambiguous historical mismatches
are excluded. This is not a general replacement of “Amazon” with “Parrot.”

Species keywords with a corrected name are linked to the right species in the
same way: once for each set of corrections, and logged. The keyword keeps its
name and its photos. A keyword whose own source names its taxon is left alone.
If the catalog does not hold the species yet, Vireo tries again at the next
start. Two keywords for one species, such as “Red-crowned Amazon” and
“Red-crowned Parrot”, stay separate until you merge them on the Keywords page.

Every changed prediction has a before/after record in `species_identity_repairs`, including
the reason, resolution version digest, and time. The repair is transactional and
idempotent. A preview is available programmatically through
`species_identity_repair.plan_repairs(connection)` on an initialized schema;
it performs only SELECT queries.

To inspect the audit:

```sql
SELECT prediction_id, before_json, after_json, reason, repaired_at
FROM species_identity_repairs
ORDER BY id;
```

Classifier cache identity includes both the label source metadata and the species
resolution policy. Old portable artifacts cannot satisfy the new runtime identity.
Text-embedding identity still depends on the prompt strings, so changing taxonomy
metadata does not require recomputing those embeddings. Corrected historical runs
are marked legacy until republished or classified under the new runtime.

Older downloaded taxonomy files and database name indexes did not retain all
alternate-name collisions. Until taxonomy is downloaded and imported again,
those unverified common names retain their raw text instead of inferring a taxon;
explicit source IDs, scientific names, and the verified red-crowned correction
continue to resolve. Downloads carry a common-name identity format version, and
imports preserve the ambiguity exclusions for database-backed review and culling.
Settings › Taxonomy says when the file on disk predates that version and offers
the download.

Keyword creation reads the catalog's `taxa` tables, which the Settings download
fills from the file. A catalog with no taxa and a current file on disk (a
Process run downloaded only the file, or the catalog was replaced) is loaded by
a `load-taxonomy` system job shortly after startup. An outdated file is not
loaded: it would link no keyword by common name.

Pipeline prediction tuples retain their identity key alongside display name,
confidence, and model through serialization and cache refresh. Encounter scoring,
consensus, rarity protection, and culling use that key. If an explicit source ID
has no scientific name in the catalog, review labels include the taxon number so
different unresolved taxa with the same common name remain distinguishable.

Accepting a source-backed prediction retains its iNaturalist ID on the keyword
and binds the local taxon directly. Existing keywords for another taxon are not
reassigned; a distinct name is used when necessary. IDs missing from the local
taxonomy remain on the keyword and are linked after a later taxonomy import,
without renaming already confirmed keywords. Label-set metadata updates for the
same source ID do not make the prompt ambiguous.

Process Review compares each prediction's identity key, and confirmed keywords
carry their own keys into both review views. Different taxa that share a display
name remain separate in conflict evidence and mixed-species detection.

## Label lists saved before identities

Lists downloaded before label sets recorded taxon IDs hold names only. Their
BioCLIP predictions are identified by name lookup, so a name the taxonomy
cannot assign to one taxon stays unresolved. For example, "Redhead" is also an
alternate English name of the Common Pochard, so that label and the iNat21
prediction of the same bird appear as two review rows. Preferring
iNaturalist's first-listed English name does not fix this: "Terciopelo" is
listed first for a plant and as an alternate for the fer-de-lance.

At startup, Vireo re-runs each legacy list's own iNaturalist query (its saved
place, taxon groups and observation filter) and identifies a prompt only when
exactly one fetched taxon has that name. Before that, it rebuilds the label
set from its source files and checks that it still matches the recorded
fingerprint; a list edited or re-downloaded since classification is not
matched. Identities are stored in `label_source_identities` under the label
set's fingerprint, not written into the list. Writing them into the list would
change the fingerprint and mark every photo classified with it as needing
reclassification. Existing predictions are stamped with `source_taxon_id` and
the source binomial, and each change is recorded in `species_identity_repairs`
with reason `label-list-source-identity`. Triggers on `predictions` stamp
rows written later under that fingerprint. The run appears in the bottom panel
as "Label List Species Ids". A list that cannot be reached is reported and
retried at the next startup.

Predictions older than label fingerprints use consensus across all saved lists,
including legacy lists that have no newer predictions. Those lists are queried
using their own provenance before consensus is marked complete. Any lookup
failure defers this pass and leaves it retryable. Case-only prompt variants
participate in the same conflict check; agreeing sources identify the prompt,
and conflicting source taxa leave it unresolved.

The legacy sentinel did not retain classifier mode, so consensus is limited
to unenriched BioCLIP text rows. Existing scientific names or taxonomy ranks
may be native Tree-of-Life evidence and are preserved. Legacy-only consensus
also snapshots source text and sidecars and rechecks them inside its writer
transaction; changed evidence leaves the pass unmarked for retry.

## Preferred bird names

In **Settings → Taxonomy → Bird names**, choose **Catalog** (the default)
or **eBird/Clements (US English)**. Vireo uses the bundled v2026 name only
for reviewed one-to-one matches. The iNaturalist ID, scientific name,
species rank and bird class must all agree with the installed taxonomy.
No eBird account or network access is needed.

Search photos by either name. For example, searching for *Maned Duck* also
finds photos identified as *Australian Wood Duck*. The Taxa sidebar keeps
the same selection when the display name changes. Keyword searches, edits
and species comparisons still use the stored identification.

The Life List name selector overrides the default for that list and its
download. Alphabetical order follows the displayed names. Life numbers,
species counts and representative photos stay the same. In eBird mode,
a known split keeps its catalog label and shows the alternatives to review.
For example, a historical Marsh Wren identification could cover Eastern or
Western Marsh Wren. Vireo does not assign either name automatically.

To compare the running catalog, download the v2026 workbook from
[Cornell's common names page](https://support.ebird.org/en/support/solutions/articles/48000804865-bird-names-in-ebird).
With Python and openpyxl installed, run:

```sh
python scripts/compare_ebird_life_list.py /path/to/workbook.xlsx > comparison.csv
```

The CSV includes linked, species-rank entries in class Aves. Each split gets
one row per possible eBird species. A split review covers historical entries: an
iNaturalist ID can persist for the narrower species after a split, while an
older photo still carries the broad identification. A candidate shares a scientific name and
needs review. An unmatched entry had no scientific-name hit.

To extend `vireo/data/ebird_names_v2026.json`, check the iNaturalist ID and
its taxon framework relationship. When the framework cites an older Clements
release, look up its species in that edition on Avibase and compare its concept
ID with the v2026 workbook. Record both sources with the mapping. A retained
binomial or eBird code alone cannot establish equivalent species boundaries.

For the additional v2026 name pairs, the linked iNaturalist records list
both English names on the same active species with no recorded taxon
changes. The Avibase entries identify the Clements concept and its
geographic coverage. Check the subspecies in that account against the
iNaturalist children and leave uncertain matches out. The comparison
script checks the target name, species code and concept ID against the
release workbook.
