# Virtual copies and snapshots

Use virtual copies to keep several independently editable looks for one photo,
such as a tight crop, a wider crop, and a black-and-white treatment.

In **Browse**, right-click one photo and choose **Create virtual copy**.
The editor opens the new copy with the original’s saved adjustments. Save
any edits you want to carry over before creating the copy.

Choose **View versions** in the same menu to open the editor with **Versions**
expanded. When editing a photo, find **Versions** beside **Edit History**.
The active version appears under the filename. Use **Editing** to switch
between the original and its copies. Save changes before switching
or confirm that you want to discard unsaved changes. Each copy has independent
geometry, color, detail, and subject/background adjustments. The underlying
file, species, location, ratings, and analysis remain shared. Browse shows the
number of copies on the original’s card. Copies do not inflate photo or
species counts.

Double-click a photo in Browse and use **Version** to choose a copy for
editing or export. Snapshots are read-only in this viewer. Its preview and
Highlights always show the original’s current edit.

**Save snapshot** records a named checkpoint of the current settings. A
snapshot is fixed. **Restore** saves those settings into the version currently
being edited. Rename or delete copies and snapshots in the editor.
Deleting a copy does not delete the source file. Creating, editing, renaming,
and deleting versions can be undone through Edit History.

Open a copy and choose **Export** to export that version. Vireo saves unsaved
changes first, checks filename collisions, and captures the selected recipe
when starting the export. Metadata settings, including location, work as for
the original. The arrow next to **Export** opens **Publication history**.
Direct iNaturalist submission uses the original photo; export a
virtual copy first if you want to upload that rendition.

All views of a photo share its versions. A bookmarked editor URL keeps
the selected copy. If another editor changes a copy, a stale save is rejected
so it cannot silently replace the newer settings.

Version records persist in the catalog and are queued for the normal XMP sync
workflow. Sync writes a Vireo-specific `photoVersions` property; scanning can
recover versions from that property when rebuilding an empty version set.
Other photo applications do not interpret this property. Subject/background
mask snapshots remain in Vireo's managed media, so back up that directory along
with the catalog and sidecars to retain those exact masks.
