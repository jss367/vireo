# Managing storage in Vireo

Open **Storage** to see how much space Vireo uses on each drive. Expand
a category to see the paths behind its total. The totals cover Vireo's
managed files. Original photo folders you cataloged in
place can occupy additional space. Imported photos waiting for transfer
are shown separately.

## Free up space before a trip

Choose **Review cleanup**. You can continue browsing during the scan.
Open **Jobs** to follow, pause or cancel it.

- **Quick cleanup** reviews thumbnails and previews. Vireo estimates
  savings using catalog records and the availability of the original
  files. Before deleting each image, Vireo reads its original and any
  companion and checks them against the recorded hashes. Photos missing
  verification data and photos on disconnected drives keep their caches.
- **Free more space** also reviews paired previews and species label
  embeddings. Rebuilding embeddings takes additional processing. Review
  downloaded model files, masks, renders and history separately. Each
  has its own confirmation and recovery costs.
- **Custom cleanup** starts with nothing selected. Choose which kinds of
  cache files to remove. For individual files, use **Manage** in the file
  list. Manual deletion bypasses the source checks and can leave you
  unable to view a photo until you reconnect its drive.

Check the paths and the estimated savings, then choose **Clear selected
files**. If the selection has changed, review it again. The result shows
the sizes of files Vireo removed. Disk free space can change by a different
amount. Canceling a job leaves completed removals in place.

## Choose what to take offline

In **Browse**, select photos and open **Local storage** in the right-click
menu or the **More** menu.

- **Cache originals for offline use** copies the selected originals to
  Vireo’s cache.
- **Prepare full-resolution files** also prepares the
  images the lightbox displays, including saved edits. Choose this before
  reviewing a set at full size without the source drive.
- To work on an entire folder, right-click its row and choose **Work
  Locally**. Use **Manage local copy** to open **Folders and history** and sync
  changes back to the source or discard the copy. A pending import has
  separate controls for sending files to network storage.

**Release cached originals** applies to the selected photos, a folder and
its subfolders, or the entire cache when started from **Storage**. The
confirmation estimates the space occupied by the cached originals. Vireo
checks the sources and keeps copies it cannot safely release. Releasing cached originals leaves your source photos, edits and local
working folders intact.

A thumbnail or preview cannot replace an original. Verify transfers and
keep a separate [backup](backup-and-restore.md) of your photos.

## How Vireo makes room for your photos

Search **Settings** for **Shared photo cache limit**. The default is 102400 MB
(100 GiB). Working JPEGs and previews each have their own maximum and share
this space with temporary RAW copies. **Storage** shows their combined use.
The catalog, backups, models, offline originals, incoming photos and finished
exports use additional space.

- Vireo removes rejected photos’ cached copies and previews unused for
  30 days first. It favors flagged and edited photos, and gives extra
  priority to photos reviewed in the past hour. Within each group, older
  accesses go first. Even a favorite can lose its preview under pressure.
- When an edit or export reads a RAW from another drive, Vireo can reuse a
  temporary copy for up to ten minutes after the last read. It sets aside
  1% of the shared limit, up to 512 MiB, for these copies. The source
  must still be connected. For travel, use **Cache originals for offline use**.
- When checking the caches or preparing a staged import or catalog backup,
  Vireo aims to leave 20 GiB or 5% of the volume free, whichever is smaller.
  Jobs also check their own space requirements. Other apps and filesystem
  snapshots can affect how much space is available.

## Choose a storage policy

Choose **Storage policy** to set the limits below for the app.
**Review policy** shows the effect before you apply it.

| Policy | Previews | Working copies | Renders and imported results | Age limit for renders and results |
| --- | ---: | ---: | ---: | ---: |
| Space saver | 4 GB | 4 GB | 2 GB | 7 days |
| Balanced | 20 GB | 20 GB | 10 GB | 30 days |
| Offline editing | 64 GB | 80 GB | 30 GB | 90 days |

**Custom** lets you set individual limits in the controls below. Lower limits
can remove working copies and previews immediately, including
previews you use offline. Routine maintenance can remove older renders
and imported results later. Protected
files can exceed the limits. Policies leave grouping history, original
photos and saved edits alone. Offline editing gives the caches more room.
It does not copy originals or reserve space on disk.

## Find a preference

Search **Settings** for a task such as “thumbnail” to distinguish the
display size in Browse from the resolution Vireo saves on disk. **Changed
settings** lists app preferences that differ from defaults and overrides
for this library. **Library overrides** shows just those overrides.
Reset a library setting to use the app preference again.
