# Prepare photos for an eBird checklist

Use an eBird checklist to find photos from a walk and export one JPEG per matched species. Vireo reads checklist data from Cornell and compares it on your computer. You choose which files to upload on eBird.

## Find the checklist

1. Open your checklist on eBird. For a [trip report](https://support.ebird.org/en/support/solutions/articles/48001201565-ebird-trip-reports), open each checklist separately. For a shared checklist, accept the share and open your own copy so you can add media.
2. In Vireo, choose a Library view that includes the walk. Open **Highlights → Checklist → Compare species with… → eBird**.
3. Paste the checklist link or its ID, such as `S12345678`. Get a [personal eBird API key](https://ebird.org/api/keygen) and paste it into the key field. Vireo keeps the key only while the comparison form is open.
4. Choose **Compare checklist**. Check the date, local time and location shown above the results. Change the radius if the walk covered more than the default 3 km from the checklist point.

## Review the matches

Vireo uses confirmed bird identifications, matching scientific names and reviewed eBird equivalents. It excludes rejected and offline photos from suggestions. It compares the camera clock with the checklist's local observation time, from the start up to the end of the recorded duration. Check the camera clock if you traveled across time zones. Photos without a capture time are skipped.

- **Matched** suggests the best eligible frame using Vireo's species ranking. Photos with camera or reviewed coordinates inside the radius take priority. Known positions outside the radius are excluded.
- **Needs review** means the ranking tied, the distance is unknown, or the checklist lacks a usable time or duration and Vireo searched the whole date. Check these photos individually before selecting them.
- **No match in this view** means Vireo couldn't match that eBird species to a confirmed identification during the visit. **No checklist match** flags a bird in your photos to check against your field notes. **Check taxonomy** flags ambiguous mappings. Vireo leaves these out of the export.

Click a thumbnail for a larger preview. Matched photos start checked. If the same photo shows two species, choose the primary bird by checking its row. Changing the status filter clears your selection.

## Export and add media

Choose **Review … selected**. Vireo starts with your Main export settings when available, uses saved edits, and suggests a checklist subfolder and filenames like `Red-tailed Hawk - IMG_1234.jpg`. Check the destination, size and metadata, especially GPS coordinates. Review the plan and choose **Start export**. Vireo may reduce JPEG quality to keep files under 20 MB. If a file is still too large, reduce its long edge and export again.

Open the checklist link and choose **Add Media** or **Manage Media** on eBird. Drag each JPEG onto the correct species, check the details and finish the upload there. See [eBird's upload instructions](https://support.ebird.org/en/support/solutions/articles/48000825713) and [photo guidelines](https://support.ebird.org/en/support/solutions/articles/48001064357).

After confirming each upload, choose **Mark uploaded** in Vireo. That records the photo and species for this checklist in the local catalog and keeps them out of the next selection. **Clear mark** removes the local reminder. Neither action changes eBird. Vireo does not check existing media on eBird.
