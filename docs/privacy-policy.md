# Privacy Policy

*Effective date: January 1, 2027*

Vireo analyzes wildlife photos on your computer. This policy explains what the app stores there and when it contacts other services.

## What Vireo stores on your computer

Your photos stay in the folders you choose. Vireo keeps its catalog, settings, and cache separately. Their locations depend on your operating system. Older installations may use `~/.vireo/`.

- When you sync ratings and keywords, Vireo writes them to XMP files beside your photos. If you use Adjust Capture Time, Vireo updates metadata in the original files and stores a history of corrections in your local catalog. In the app, Vireo removes temporary backups after it verifies the entire batch unless you choose to keep them. The capture-time API keeps backups when you omit `keep_backups`.
- The catalog is a SQLite database that stores photo metadata, keywords, predictions, edits, collections, and library settings.
- Vireo also stores thumbnails, downloaded models, text embeddings, segmentation masks, and taxonomy data.
- Vireo saves your settings and preferences in its data folder.

The catalog can include GPS coordinates, timestamps, and camera information from your photos. The next section explains when features like maps and iNaturalist use that information.

All AI classification and detection runs locally on your device. No photos are sent to any server for analysis.

## Data that leaves your device

Vireo contacts external services in the following ways:

- **iNaturalist** — On startup, Vireo may query the taxonomy API to resolve unknown keyword names. Only the keyword text is sent. When you review species with two names, Vireo asks for iNaturalist's current names and sends only the species' iNaturalist ID numbers. If you connect an account, Vireo contacts iNaturalist to authorize access, verify your username, and renew upload tokens. While you review an observation, Vireo sends iNaturalist your username, any connected token and the observation date to look for possible duplicates, and may load thumbnails of matching observations. Review on iNaturalist uploads the photo with any notes before you save an observation. The review link includes the selected species, date, and any open coordinates, which may appear in browser history. When you publish directly, Vireo sends the photo and selected details, which may include GPS coordinates, species name, observation date, tags, description, and geoprivacy setting. Submitted data is governed by [iNaturalist's privacy policy](https://www.inaturalist.org/pages/privacy).

- **HuggingFace Hub** — When you download AI models, Vireo fetches model weights from HuggingFace. This includes the species classifiers and the MegaDetector subject detector. No photos or personal data are sent. If you provide a HuggingFace token for private model access, it is sent as an authentication header.

- **iNaturalist Open Data / AWS** — Vireo downloads public taxonomy and species list data. No personal data is sent.

- **[eBird](ebird.md)** — When you compare a checklist, Vireo sends your personal eBird API key and the identifiers for the checklist, location and species to Cornell. Comparison happens locally. Vireo does not save the key or send photos to Cornell. If you mark a photo uploaded, Vireo records the checklist, species, photo and time in your catalog.
- **Google Photos** — If you connect an account, Vireo requests your Google account identifier and email to identify the destination and renews access when needed. When you confirm an upload or enable an automatic rule, Vireo sends Google the JPEGs, filenames, selected metadata including any requested GPS coordinates, and the album name or identifier when applicable. If you enable album access, Vireo requests read permission for content created by the app. To compare species, it sends the album identifier to Google, requests the media identifiers in that album, and matches them to this catalog locally. Anyone with access to an album may see new photos. See [Google’s privacy policy](https://policies.google.com/privacy).

- **Google Maps Platform** — Only if you configure a Google Maps API key, Vireo uses Google's Geocoding, Maps JavaScript, and Places APIs. It can turn photo coordinates into place names, provide location autocomplete, and show nearby parks, landmarks, and administrative areas while you review photo locations. These features send the relevant photo coordinates, search text, and selected place details to Google. If you do not provide a key, these Google-powered features are inactive.

- **Map tile providers** — When you open the Map page, or review photo locations without a Google Maps key, Vireo loads the Leaflet library from `unpkg.com` and downloads map tiles from third-party providers (OpenStreetMap, Esri/ArcGIS World Imagery, OpenTopoMap). The map auto-fits to your photos' coordinate markers, so the resulting tile requests can reveal the regions of the world where your geotagged photos are located. The marker positions themselves are computed and rendered locally; only the tile-coordinate requests reach those providers.

- **Troubleshooting with an assistant** — When you open a connected chat from Jobs, Vireo passes a troubleshooting request and a temporary case reference to the assistant app. After you send the request, your assistant can read the job summary and check current system health. Its service may receive those details. You can also copy a summary to paste into a chat yourself. The troubleshooting tools exclude photos, coordinates, paths and raw logs. Other tools you have connected to the assistant keep their existing permissions.

- **Bug reports** — Vireo lets you review an issue before opening GitHub. Opening a prefilled issue sends your description and, if selected, your Vireo version, operating system and architecture to GitHub in the URL. Your browser may save the URL in its history. You can edit the draft on GitHub before posting it publicly. You can also download a separate diagnostics file with recent logs, job history, library details, system information and redacted settings. Vireo keeps this file on your device. Check it for private information such as file paths before sharing it.

Vireo has no analytics, usage telemetry, advertising trackers, persistent installation identifiers, or automated crash reporting.

## Website measurement

When you visit `vireo.photo`, we use Cloudflare Web Analytics to understand aggregate website traffic and performance. The information available to us includes pages visited, referring sites, browser, operating system, country, and page-performance metrics such as page load time and Core Web Vitals. Cloudflare Web Analytics does not record URL query strings. We use this information only to understand how people discover Vireo and how the website performs.

Cloudflare Web Analytics does not use cookies, browser storage, persistent identifiers, or cross-site tracking. Cloudflare says Web Analytics does not collect or use visitors' personal data and does not track individual end users across customers' websites. Vireo does not receive or store your IP address. Learn more in [Cloudflare's Web Analytics documentation](https://developers.cloudflare.com/web-analytics/).

Installer files are hosted by GitHub. GitHub provides the Vireo project with an aggregate download count for each release file and handles download requests under [GitHub's privacy statement](https://docs.github.com/en/site-policy/privacy-policies/github-general-privacy-statement). These counts are not connected to identifiable website visitors by Vireo.

## Credentials

When you connect iNaturalist through your browser, Vireo stores the OAuth access token in your operating system’s credential store and keeps the short-lived upload token in memory. Vireo saves your username, the public application ID, and a reference to the credential in `inat-oauth.json` in its data folder. You can remove the local authorization in **Settings → Integrations → iNaturalist**.

For [Google Photos](google-photos.md), Vireo stores the Desktop client credentials and refresh token in your operating system’s credential store. The access token stays in memory. Vireo saves your email, account reference, album references, and rules in `google-photos.json` in its data folder. The catalog records upload history. Disconnecting removes the local credential, email, and rules. Album references, history, and photos already in Google Photos remain.

Manually entered API tokens and keys for iNaturalist, HuggingFace, and Google Maps are stored in plaintext in `config.json` in Vireo’s data folder. Vireo sends each credential only to the service it belongs to. Protect this file as you would any file containing credentials.

## Changes to this policy

If this policy changes, the updated version will be posted in the Vireo repository with a new effective date.

## Contact

For privacy questions, open an issue at [github.com/jss367/vireo](https://github.com/jss367/vireo/issues).
