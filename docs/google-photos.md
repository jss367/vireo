# Publish photos to Google Photos

You can upload edited JPEGs from Export or set a rule to send new favorites while Vireo is open. Both use Vireo’s [export metadata settings](export-metadata.md). Your originals and saved edits stay local. Uploads use your Google storage.

## Connect your account

1. In [Google Cloud](https://console.cloud.google.com/apis/library/photoslibrary.googleapis.com), select or create a project and enable the **Photos Library API**.
2. Configure the [OAuth consent screen](https://console.cloud.google.com/auth/overview). If the project is in testing, add your Google account as a test user. Create a **Desktop app** OAuth client under **Clients** and download its JSON file. Keep this file private.
3. Open **Settings → Integrations → Google Photos** in Vireo on the same computer. Choose the JSON file, click **Connect Google Photos**, and approve access in your browser. Return to Vireo and check the email address.

Vireo uses [Google’s desktop sign-in flow](https://developers.google.com/identity/protocols/oauth2/native-app) and requests your email and [permission to add photos and create albums](https://developers.google.com/photos/overview/authorization). It cannot browse unrelated photos or albums. Use the same client and account when reconnecting so Vireo recognizes previous uploads and albums. If authorization expires, disconnect and reconnect.

## Send a selection

1. Open **Export** in Library, Browse, or the photo editor. Choose a JPEG preset, size, and metadata. The local destination folder is ignored.
2. For a trip album, open the trip view in Library and choose **Best photo per confirmed species with suggested edits** under **Photo preparation**. Check the preparation notes. Species without a clear winner can be skipped. A single frame chosen for multiple species is sent once.
3. Click **Google Photos…** and enter an album name, choose one Vireo created, or leave it blank to add to the library alone. Typing the name of an album created elsewhere can create a separate album.
4. Click **Review upload**. Check the account, album, number of photos, and metadata. For example, to send a Brazil selection with GPS, choose the **Main** preset with **Location** checked and verify how many selected photos have coordinates. The JPEG includes available coordinates. Google controls how it displays or shares location.
5. Confirm the upload. Follow progress in **Jobs** and check each photo’s publication history. Vireo renders one temporary file at a time and removes it after sending.

Vireo compares against this catalog’s upload history for the same account, client, and album. Unchanged uploads are skipped. Choose whether to send changed photos as new copies. If an upload was interrupted after Google may have received it, check Google Photos before explicitly retrying. Vireo uses its original album names even if you rename an album in Google Photos.

## Find species missing from an album

Open **Highlights → Checklist** for the trip or saved view you want to check. In versions with a separate **Life List** tab, use that tab. Choose **Compare species with… → Google Photos** and select a Vireo album. The same selector opens the iNaturalist comparison.

By default, Vireo checks its local upload history. To detect photos removed or moved in Google Photos, use **Settings → Integrations → Google Photos → Enable album access**. Approve the [additional read permission](https://developers.google.com/photos/overview/authorization) with the same Google account. Your automatic upload rules stay in place. Return to the comparison and refresh.

The comparison uses confirmed species in the whole view. A different photo of a species in the album counts, even if the photo came from another trip. Vireo can identify only photos linked to this catalog through its upload history. A photo added outside Vireo might show a species listed as missing.

- **Missing** shows species with no matching photo in the album. The best available photo for each is selected. Offline and rejected photos count toward the checklist but are never suggested for upload.
- **Better photo available** means another photo in this view ranks above the one in the album. Select it if you want to send an additional photo.
- **Uploaded** covers the remaining species with a matching photo.
- **Unconfirmed** means a past upload may have succeeded. Check Google Photos before manually retrying from Export.

Select the photos you want, click **Review** next to the photo count, and check the JPEG preset, suggested edits, and GPS settings. A photo representing several species is sent once. Choose **Google Photos…** and review the upload. If a previously uploaded JPEG has left the album, you must explicitly choose to upload it again. After the job finishes, refresh the comparison.

## Automatically send new favorites

In **Settings → Integrations → Google Photos**, choose **Five stars**, manually chosen **Highlights**, a collection, or a saved view. Choose a saved JPEG preset and an optional album. Click **Review rule** and check the scope and metadata before enabling it. Automatic uploads are off by default.

- **Include current matches** is off by default. Leave it off to exclude all photos that already qualify when you enable the rule.
- Vireo checks every minute while open. A photo must qualify twice. Rejected photos and photos with a previous successful or unconfirmed upload to that destination are skipped. Review later edits manually in Export.
- A rule keeps the JPEG and metadata settings you approved. Recreate the rule to change those settings or after changing the saved view or collection filter.
- Vireo retries failed jobs after a delay. Pause, resume, or remove a rule in Settings. Removing a photo from the source or lowering its rating leaves Google Photos copies alone.

**Disconnect** removes the local credential and all automatic rules on this device. Vireo retains album references and catalog publication history. To withdraw Google’s authorization, remove the app in [Google Account connections](https://myaccount.google.com/connections). Manage existing photos and album sharing in Google Photos.
