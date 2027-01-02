# Photo export metadata

Metadata is opt-in. The export API's `metadata_fields` selection controls each
category; API requests do not automatically apply a saved preset. The exporter
writes an allowlist to the rendered image rather than copying source metadata
wholesale. Original orientation, dimensions, thumbnails, and unrelated metadata
are never copied as attributes of a cropped or resized derivative.

## Species names

Under **Include metadata in exported files**, select **Common names**,
**Scientific names**, or both. For example, the same photo can carry
`Black-crowned Night Heron` and `Nycticorax nycticorax` as separate
XMP Subject and IPTC Keywords entries. Vireo includes the available names
of all linked species in the photo. It skips missing names and ignores
unconfirmed predictions. **Species as tagged** keeps the catalog labels,
including custom tags without a taxonomy link. Existing presets keep this
behavior. Identical keywords are written once.

**Common names** follows **Settings → Taxonomy → Bird names**. With eBird
selected, a verified match can write *Maned Duck* while **Species as tagged**
still writes *Australian Wood Duck*. Unverified matches and known splits
keep the catalog common name. Changing this setting leaves saved tags,
filenames, and the original photos and sidecars alone.

To name a JPEG `Nycticorax nycticorax.jpg`, choose `{scientific_name}` in
the naming template. Filename and metadata choices are independent.
For a photo tagged with several species, this template uses the one
highlighted species if there is exactly one. Otherwise it uses the first
species in catalog order. If the chosen species lacks a scientific name,
the token becomes `unknown`. A template with both `{species}` and
`{scientific_name}` uses the same species for both. Existing templates
with just `{species}` keep their original ordering.

## Export history

Open a photo in Library, select one photo in Browse, or open the editor.
Expand **Export history** to see the latest exports first. Each entry shows
the final path, date, version, saved preset name when supplied, output size,
format, and metadata choices. **Exported** and **Not yet exported** in Library
filter by recorded history, even when the export drive is offline.

For example, choose an **Exports** folder alongside **Raw Files** and use
`{date}/{original}` as the naming template. Exporting `DSC_1234.NEF` can
produce `Exports/2026-04-18/DSC_1234.jpg`. Vireo records that link in the
catalog. The RAW file, its XMP sidecar and any camera JPEG pairing stay intact.

- On Mac, right-click one photo and choose **Reveal in Finder** to select
  the original. Vireo adds **Reveal paired JPEG in Finder** for a RAW with a companion
  and **Reveal latest JPEG export in Finder** for a photo with a recorded JPEG
  export. Both commands can appear together. Use the history for earlier
  exports and other formats.
- **Open** and the file manager action (**Reveal in Finder** on Mac) verify
  the file’s contents first.
  If you moved or renamed the file, choose **Locate** and select the unchanged
  image. Vireo verifies the SHA-256 checksum, even for metadata-free files.
  Editing an exported file in another application changes its checksum.
- **Re-export** reviews the settings saved with that entry, even if the preset
  has changed or been deleted. Vireo uses the latest saved edit and current
  metadata for the same version. Existing files keep their names and new
  copies get a numbered suffix when necessary. A deleted version's exports
  remain listed. The edit status compares saved adjustments only. Changes to
  keywords, GPS or the original file do not change that status.
- To look up the source from a finished file, select **Export ID** under
  metadata when exporting. This adds a random ID for that copy to XMP
  `xmpMM:InstanceID`. Paste the value into the **Workflow → Export ID** filter
  in the same catalog. The ID contains no source path or catalog number.
- **Download history (JSON)** saves a portable record for one photo, including
  source and output paths, settings, checksums and edit recipes. Keep this
  file private and back up the catalog. Removing a photo from the catalog
  removes its history and leaves the exported files on disk.

[Google Photos uploads](google-photos.md) appear in publication history. Temporary JPEGs used for these uploads do not count as local file exports.

History starts with successful photo exports made after the upgrade. It survives
job cleanup. Vireo does not scan for older exports or record temporary files
made for iNaturalist or website publishing.

## Capture dates, times, and offsets

The catalog timestamp is authoritative, including its fractional seconds and any
explicit UTC offset. Source evidence comes from the stored `photos.exif_data`
snapshot, so offline originals remain exportable. Export does not re-read an
original, guess a timezone from coordinates, or use the computer's timezone.
Rescan the original to refresh an outdated metadata snapshot.

For a catalog timestamp without an offset:

1. Use EXIF `DateTimeOriginal` and `SubSecTimeOriginal` (falling back to
   `SubSecTime`). Only when `DateTimeOriginal` is absent, use `CreateDate` and
   `SubSecTimeDigitized` (falling back to `SubSecTime`).
2. Require the source wall time to equal the catalog wall time, including
   fractional seconds. Trailing zeroes are equivalent: `.24` equals `.240000`.
   A changed time, missing time, or inconsistent fraction cannot recover an offset.
3. Use the paired `OffsetTimeOriginal` or `OffsetTimeDigitized`, respectively,
   falling back to `OffsetTime` when the paired tag is absent. An inline source
   offset is also supported. Digitized offsets never override original offsets.
4. An XMP `DateTimeOriginal` with the same source wall time may supply an offset
   or corroborate it. Conflicting inline, paired EXIF, or matching XMP offsets
   leave the catalog time timezone-free. Invalid offsets are unavailable.

Selecting both capture date and capture time writes EXIF `DateTimeOriginal` and
`CreateDate`, their separate subsecond/offset tags, XMP EXIF `DateTimeOriginal`,
XMP `CreateDate`, and XMP Photoshop `DateCreated`. XMP carries fractions and offsets
inline. Unknown offsets stay absent in EXIF and XMP.

Date selection independently writes IPTC `DateCreated`. Time selection writes
IPTC `TimeCreated` **only when a supported offset is known**. IPTC cannot represent
fractional seconds, and ExifTool otherwise fills an omitted offset from the host
timezone. With an unknown offset, this IPTC field is reported unavailable;
EXIF/XMP still carry the timezone-free time when both date and time are selected.
Selecting time alone cannot write a full date or represent fractional seconds.

## Coordinates and named places

Coordinates use `db.locations.get_effective`: the complete catalog photo GPS pair
wins, including edited coordinates; otherwise the selected coordinate-bearing
location keyword supplies the pair. The axes are never mixed. Cached place-center
coordinates and source GPS never replace this effective pair. EXIF and XMP GPS
receive the same coordinates.

A pair that comes from a location keyword is the place's map point, so the file
says it was assigned: EXIF and XMP `GPSProcessingMethod` are `MANUAL`. When the
place has an accuracy radius (set it on the Keywords page), EXIF and XMP
`GPSHPositioningError` carry it in meters. Without a radius, the file carries no
error value and `location_accuracy` reports `unavailable:place_has_no_radius`.
The export preview counts these positions and how many have no radius.

Names use the catalog location leaf and its location-only ancestors, using the
same selection as sidecar synchronization. A hierarchy needs no coordinates.
The current leaf is written as XMP IPTC Core `Location`, IPTC `Sub-location`, and
XMP IPTC Extension `LocationShownSublocation`. The full broadest-to-leaf path is
written as Lightroom `HierarchicalSubject`; this includes county and other levels
without pretending they are cities or states.

The catalog tree retains names without semantic level labels. City, state/province,
and country are populated only from supported typed evidence, in this order:

1. The newest locally cached place response with the exact current leaf place ID
   and leaf name. Components typed `locality`/`postal_town`,
   `administrative_area_level_1`, and `country` supply the respective fields only
   when their names occur in the current catalog path.
2. Stored XMP `City`/`State`/`Country` or IPTC
   `City`/`Province-State`/`Country-PrimaryLocationName`, again only when the value
   occurs in the current path. Conflicting XMP/IPTC values are not used.

These fields are written to matching XMP Photoshop, IPTC, and XMP IPTC Extension
Location Shown fields, using the [ExifTool XMP tag definitions](https://exiftool.org/TagNames/XMP.html).
Missing semantic labels are reported unavailable; they are not inferred from
tree depth. Export makes no geocoding requests. Clearing or changing a catalog
location does not restore an old source place or source coordinates. Location
hierarchies are independent of the species keyword selection. IPTC text is UTF-8.

## Export results

When metadata is selected, `metadata_summary` counts provenance and unavailable
reasons by field, for **successfully written outputs only**. Species keywords,
rating, and camera are catalog-only categories reported as `catalog` when the
value is present and as `unavailable:no_<kind>` when the selected category has
nothing to write. For example:

```json
{
  "capture_timestamp": {"catalog": 1},
  "capture_offset": {"source_exif": 1},
  "location_coordinates": {"catalog_exif": 1},
  "location_city": {"unavailable:untyped_or_missing": 1},
  "species_keywords": {"catalog": 1},
  "rating": {"catalog": 1},
  "camera": {"catalog": 1}
}
```

Offset reasons distinguish missing/invalid source evidence, changed timestamps,
and conflicting offsets. `capture_subsecond` and `iptc_capture_time` report
representation limits. With `collect_files: true`, `metadata_details` also lists
each successful output's `photo_id`, `path`, and field provenance. Excluded
categories have no diagnostic entries. Unavailable source fields do not fail an
image export; metadata write failures remain export errors and the incomplete
output is removed.

IPTC text fields have byte limits (32 for sublocation/city/state, 64 for country).
Longer names remain complete in XMP; the corresponding IPTC field is omitted and
reported as `iptc_location_<field>: unavailable:exceeds_<limit>_bytes`, preventing
ExifTool from silently truncating a place name.

## Preparing an iNaturalist batch

In Vireo's iNaturalist dialog, check **Prepare a batch with scientific filenames
and a local checklist** and choose **Export JPEGs**. Each photo needs a species
with a unique iNaturalist match in the catalog. If a common name is ambiguous,
try its scientific name. Check your metadata choices before exporting. The
browser export marked **without GPS** omits coordinates. The date option
includes the calendar date only.

Vireo creates a new folder under the destination. Upload only the JPEGs in
`photos/`. Keep the adjacent `manifest.json` private. It records the expected
species and iNaturalist ID for each file. The export job accepts
`"prepare_batch": true` on `POST /api/inat/export` and returns the photos
directory in `result.destination` and the checklist path in `result.manifest`.
If the job fails or is canceled, some JPEGs may remain. Wait for a successful
job with a checklist before uploading.

### Using finished JPEGs

To preserve existing edits, run the following command from the Vireo source
directory. Supply a JSON array in `reviewed.json`, with one entry per JPEG.
Include `taxon_id` when verified against iNaturalist. You can look it up with
`GET /api/inat/species-match?name=Agelaius%20phoeniceus`. Check the returned
scientific name before using the response's `id`.

```json
[{"source":"/path/to/photo.jpg","common":"Red-winged Blackbird","scientific":"Agelaius phoeniceus"}]
```

```sh
python3 -m vireo.inat_batch stage < reviewed.json
```

The command prints the new temporary directory. It copies the JPEGs byte for
byte, including any embedded location and time, and records source paths in
the private checklist. Repeated species get numbered filenames. Remove the
temporary directory when the uploader no longer needs the files.

### Checking the uploader

Scientific filenames can still lead to incorrect suggestions. Read the
identification actually selected on each card. In `cards.json`, record one
entry per filename, repeating the selection for grouped photos. Include
`taxon_id` when visible. Use an empty species string for an unconfirmed field.

```json
[{"filename":"Agelaius phoeniceus.jpg","species":"Common Blackbird"}]
```

```sh
python3 -m vireo.inat_batch audit /path/to/manifest.json < cards.json
```

This example flags the incorrect blackbird. Correct the selection in the
uploader, read the cards again and rerun the check. Exit code 0 means every
file matched. Code 1 reports missing, duplicate, unexpected or mismatched
entries. Code 2 signals invalid input or a file error. Both commands run
locally and leave publication to the user.
