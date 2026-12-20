# Species label provenance

Browse’s photo detail panel shows the evidence for each assigned species. Expand a species evidence row to see its reviewer, reason, evidence source, supporting frames, subject detection, and confidence meaning. The editor updates that assignment without changing any photographer flags.

The identification methods are:

- **Manual / unspecified:** someone added the label without recording how they identified it. Historical manual confirmations retain this state.
- **Direct visual confirmation:** the reviewer identified the species from the assigned photo.
- **Inferred from adjacent frames:** the reviewer used context from other frames. This requires supporting frame IDs or an explanation.
- **Model proposed:** the identification is a machine proposal, distinct from a human confirmation.
- **Imported / unknown:** the original identification method is unknown.

An omitted numerical confidence stays unknown. Supplying a number requires an explicit explanation of what it measures; a model similarity score need not be a calibrated probability.

API clients can include a `provenance` object in `POST /api/encounters/species` when adding or confirming a species:

```json
{
  "species": "Mallard",
  "photo_ids": [123],
  "add": true,
  "provenance": {
    "method": "adjacent_frames",
    "reviewer": "Wildlife reviewer",
    "reason": "The same subject is clearly visible in the following frame",
    "supporting_photo_ids": [124],
    "evidence_source": "Burst review",
    "confidence": null
  }
}
```

Update evidence for an existing species assignment with `POST /api/photos/{photo_id}/species/{keyword_id}/provenance`, using the provenance object itself as the request body. `GET /api/photos/{photo_id}` includes `species_assignments`, keyed by the actual attached keyword IDs. Multiple species on one photo retain independent evidence. An optional `detection_id` must belong to that photo and can only be used with a single-photo assignment.

Attribution is stored on the catalog’s photo-keyword association, independently of the existing keyword authorship stamp. Per-item history preserves the before and after attribution for undo and redo, including encounter edits that also change cached grouping. Supporting frames must be visible in the active workspace when evidence is recorded. The standard keyword synchronization queue continues to handle species labels; these richer evidence fields are stored in the catalog and edit history.

Photo pairing, duplicate resolution, and folder/archive collisions carry evidence to the surviving photo. Existing evidence on the survivor wins a collision. Copied subject references retain their original photo in `subject_photo_id`; editing other evidence can preserve that historical reference, including after its source photo is deleted. New subject references must still identify a detection in the assigned photo. Previously recorded supporting-frame links can also be retained without inventing replacement frames.

## Conflicting evidence on a saved assignment

In Browse, expand the species and select **Report conflicting evidence**. Give the reviewer, the reason for questioning that assignment, and a reference to the evidence. Review lists outstanding conflicts under **Species assignment conflicts**. Open a photo from that list to retain the label, change the species, or remove the assignment. Each resolution records its own reviewer and evidence. Photo details keep earlier reviews, including reviews of removed assignments.

API clients read the photo’s `review_workspace_id` and the assignment’s `review_version` from `GET /api/photos/{photo_id}`. Post them as `observed_workspace_id` and `review_version` to `/api/photos/{photo_id}/species/{keyword_id}/review`, together with `action`, `reviewer`, `reason`, and `evidence_source`. Use `report` to open the conflict. For resolution, read the current version and use `retain`, `remove`, or `amend` with the replacement `species`. A stale version returns HTTP 409. The standard undo and redo endpoints apply to each decision.

`GET /api/species/assignment-conflicts` lists outstanding assignments visible in the active workspace. In photo details, an assignment with a null `review` has no conflict review recorded. A non-null review contains the original evidence, the conflict report, and a `resolution` that stays null until someone resolves it.

MCP clients can use `list_assignment_conflicts`, `get_photo`, and `review_species_assignment` for the same workflow.

## Identifying individual subjects

The catalog can keep a separate identification for each animal in a photo.
Every workspace containing the photo sees the same decisions. Existing photo
keywords and unresolved photo identifications stay at photo level. Vireo
never infers which animal a legacy keyword describes.

### Read a photo

`GET /api/photos/123/subject-identifications` returns `workspace_id`, `photo_id`
and `subjects`. Each entry includes the original frame identifier, normalized
box, current detection ID when available, review version, and identification.
A review creates a permanent observation ID on the first decision.
The current detection link is computed when reading. Only a single exact
match on the same frame and box can reconnect. The detection number, primary
subject, and position in the list can all change.

- A saved observation with `detection_id: null` keeps its decision and original
  region. Display it separately. Only draw its box on the matching frame.
- A detection with a `blocked_reason` has ambiguous or unverified geometry.
  Show the reason and disable saving for that detection.
- An `unreviewed` region has no current human identification. An `unknown`
  region means the reviewer examined it and chose to leave it unidentified.

### Save one decision

Send `PUT` to the same URL with the workspace and review version from the read.
Use one target per request. Use `detection_id` on the first decision, then
`observation_id` to edit a saved observation. An example request follows.

```json
{
  "observed_workspace_id": 1,
  "detection_id": 501,
  "review_version": "<value from GET>",
  "status": "tentative",
  "candidates": ["European Bee-eater", "Blue-cheeked Bee-eater"],
  "missing_evidence": "A clear side view",
  "provenance": {
    "method": "direct_visual",
    "reviewer": "Sam",
    "reason": "The cheek is partly hidden"
  }
}
```

A `confirmed` decision takes one `species` name. A `tentative` decision takes
one to twenty distinct `candidates` and optional `missing_evidence`. Omit these
fields for `unknown` or `unreviewed`. Human provenance is optional. The subject
comes from the request target. Omit detection IDs inside the provenance.

A successful write returns `changed`, `observation_id`, and an `entry_id` for
a new history step. Read again for the next version. On HTTP 409, reload the
subject and review the conflict before retrying. Undo and redo check the
shared decision, including edits made in other workspaces.

Confirming two animals of the same species produces one photo keyword.
Changing the last confirmation withdraws the keyword only when the subjects
were its sole source. Change the subject decisions before removing a supported
species from the photo. Only photo keywords travel through XMP. Back up the
catalog to preserve regions, review states, evidence and alternatives.
